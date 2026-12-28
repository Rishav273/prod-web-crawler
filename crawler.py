import os
import re
import time
import asyncio
import hashlib
import logging

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit, urldefrag

import scrapy

from bs4 import BeautifulSoup
from dotenv import load_dotenv
from psycopg_pool import AsyncConnectionPool
from scrapy.crawler import CrawlerProcess
from scrapy.downloadermiddlewares.redirect import (
    MetaRefreshMiddleware,
    RedirectMiddleware,
)
from scrapy.exceptions import DropItem, IgnoreRequest
from w3lib.url import canonicalize_url


# ============================================================
# 1. CONFIGURATION
# ============================================================

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "dbname": os.getenv("DB_NAME", "crawler_db"),
    "user": os.getenv("DB_USER", "crawler"),
    "password": os.getenv("DB_PASSWORD"),
}

DB_POOL_MIN_SIZE = int(os.getenv("DB_POOL_MIN_SIZE", 1))
DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", 10))
DB_POOL_TIMEOUT_SECONDS = float(
    os.getenv("DB_POOL_TIMEOUT_SECONDS", 10)
)

CONCURRENT_REQUESTS = int(os.getenv("CONCURRENT_REQUESTS", 4))

MAX_PAGES_PER_RUN = int(os.getenv("MAX_PAGES_PER_RUN", 500))
MAX_PAGES_PER_DOMAIN = int(os.getenv("MAX_PAGES_PER_DOMAIN", 200))
MAX_CRAWL_DEPTH = int(os.getenv("MAX_CRAWL_DEPTH", 3))

DOMAIN_DELAY_SECONDS = float(os.getenv("DOMAIN_DELAY_SECONDS", 5))
FRONTIER_POLL_SECONDS = float(os.getenv("FRONTIER_POLL_SECONDS", 2))
IDLE_SHUTDOWN_SECONDS = int(os.getenv("IDLE_SHUTDOWN_SECONDS", 20))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", 2))

RETRY_BASE_DELAY_SECONDS = int(
    os.getenv("RETRY_BASE_DELAY_SECONDS", 10)
)
MAX_RETRY_BACKOFF_SECONDS = int(
    os.getenv("MAX_RETRY_BACKOFF_SECONDS", 3600)
)

DOMAIN_ERROR_COOLDOWN_BASE_SECONDS = float(
    os.getenv("DOMAIN_ERROR_COOLDOWN_BASE_SECONDS", 10)
)
DOMAIN_ERROR_COOLDOWN_MAX_SECONDS = float(
    os.getenv("DOMAIN_ERROR_COOLDOWN_MAX_SECONDS", 300)
)

LEASE_DURATION_SECONDS = int(
    os.getenv("LEASE_DURATION_SECONDS", 300)
)
LEASE_RECOVERY_INTERVAL_SECONDS = int(
    os.getenv("LEASE_RECOVERY_INTERVAL_SECONDS", 60)
)

ENABLE_PLAYWRIGHT = (
    os.getenv("ENABLE_PLAYWRIGHT", "true").lower() == "true"
)

PLAYWRIGHT_MAX_CONTEXTS = int(
    os.getenv("PLAYWRIGHT_MAX_CONTEXTS", 2)
)

PLAYWRIGHT_MAX_PAGES_PER_CONTEXT = int(
    os.getenv("PLAYWRIGHT_MAX_PAGES_PER_CONTEXT", 2)
)

CRAWLER_VERSION = "0.3"
CRAWLER_CONTACT = os.getenv("CRAWLER_CONTACT", "").strip()
USER_AGENT = os.getenv("USER_AGENT", "").strip() or (
    f"MyResearchCrawler/{CRAWLER_VERSION} (+{CRAWLER_CONTACT})"
    if CRAWLER_CONTACT
    else f"MyResearchCrawler/{CRAWLER_VERSION}"
)

# Common assets that are not useful as HTML pages.
SKIPPED_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".svg",
    ".ico", ".mp3", ".mp4", ".avi", ".mov", ".webm",
    ".woff", ".woff2", ".ttf", ".eot",
    ".zip", ".gz", ".rar", ".7z",
}

# HTTP statuses handled by the spider callback instead of
# HttpErrorMiddleware. Redirect statuses (301/302/303/307/308) are
# intentionally excluded so RedirectMiddleware can follow them.
# (handle_httpstatus_all=True would also disable redirect following.)
HANDLED_HTTP_STATUSES = (304, *range(400, 600))


# ============================================================
# 2. DATABASE POOL & TEXT SANITIZATION
# ============================================================

_pool: AsyncConnectionPool | None = None
_pool_lock: asyncio.Lock | None = None


async def get_pool() -> AsyncConnectionPool:
    global _pool, _pool_lock

    if _pool is None:
        if _pool_lock is None:
            _pool_lock = asyncio.Lock()

        async with _pool_lock:
            if _pool is None:
                if not DB_CONFIG.get("password"):
                    raise RuntimeError(
                        "DB_PASSWORD is not set. Configure it in the "
                        "environment or .env before starting the crawler."
                    )

                pool = AsyncConnectionPool(
                    conninfo="",
                    kwargs=DB_CONFIG,
                    min_size=DB_POOL_MIN_SIZE,
                    max_size=DB_POOL_MAX_SIZE,
                    timeout=DB_POOL_TIMEOUT_SECONDS,
                    open=False,
                    name="crawler",
                )
                await pool.open(wait=True)
                _pool = pool

    return _pool


async def close_pool() -> None:
    global _pool, _pool_lock

    pool = _pool
    _pool = None
    _pool_lock = None

    if pool is not None:
        await pool.close()


async def get_seed_urls():
    async with (await get_pool()).connection() as conn:
        async with conn.cursor() as cursor:
            await cursor.execute("""
                SELECT source_url
                FROM crawl_sources
                WHERE enabled = TRUE
                ORDER BY id;
            """)

            rows = await cursor.fetchall()

    return [row[0] for row in rows]


# PostgreSQL TEXT fields cannot contain NUL bytes, and control
# characters make extracted text noisy.
_UNSAFE_TEXT_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def sanitize_text(value):
    if value is None:
        return None

    if not isinstance(value, str):
        value = str(value)

    return _UNSAFE_TEXT_RE.sub("", value)


def parse_retry_after(value):
    """
    Parse an HTTP Retry-After header (seconds or HTTP date) into seconds.
    """
    if value is None:
        return None

    if isinstance(value, bytes):
        value = value.decode("latin-1", errors="ignore")

    text = str(value).strip()

    if not text:
        return None

    if text.isdigit():
        return min(int(text), MAX_RETRY_BACKOFF_SECONDS)

    try:
        retry_at = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None

    if retry_at is None:
        return None

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)

    delay = int((retry_at - datetime.now(timezone.utc)).total_seconds())

    return max(0, min(delay, MAX_RETRY_BACKOFF_SECONDS))


# ============================================================
# 3. URL UTILITIES & REDIRECT SCOPE
# ============================================================

ALLOWED_HOST_ROOTS = set()


class OffDomainRedirectError(IgnoreRequest):
    """Raised when a redirect points outside the configured seed domains."""


def should_abort_browser_request(request):
    # Avoid downloading resources that are unnecessary
    # for extracting page text.
    if request.resource_type in {"image", "media", "font"}:
        return True

    # Keep browser-originated network activity within
    # the configured seed domains.
    hostname = get_hostname(request.url)

    if not hostname:
        return False

    return not is_allowed_host(
        hostname,
        ALLOWED_HOST_ROOTS
    )


def normalize_url(url):
    """
    Normalize a URL and remove its fragment.

    Fragments identify locations within a page, not separate
    server-side resources.
    """
    if not url:
        return None

    try:
        url, _ = urldefrag(url)
        url = canonicalize_url(url)

        parsed = urlsplit(url)

        if parsed.scheme not in ("http", "https"):
            return None

        if not parsed.hostname:
            return None

        if parsed.username or parsed.password:
            return None

        return url

    except (ValueError, TypeError):
        return None


def get_hostname(url):
    try:
        return (urlsplit(url).hostname or "").lower()
    except ValueError:
        return ""


def is_allowed_host(hostname, allowed_roots):
    """
    Allow the seed hostname and its subdomains.

    Example:
        seed: python.org
        allowed: python.org, www.python.org, docs.python.org
    """
    if not hostname:
        return False

    hostname = hostname.lower()

    return any(
        hostname == root or hostname.endswith("." + root)
        for root in allowed_roots
    )


def should_skip_url(url):
    path = urlsplit(url).path.lower()
    return any(path.endswith(ext) for ext in SKIPPED_EXTENSIONS)


def get_seed_root(hostname):
    hostname = hostname.lower()

    if hostname.startswith("www."):
        return hostname[4:]

    return hostname


def _reject_off_domain_redirect(result, spider):
    if isinstance(result, scrapy.Request):
        allowed_roots = getattr(spider, "allowed_roots", None)
        if not allowed_roots:
            allowed_roots = ALLOWED_HOST_ROOTS

        hostname = get_hostname(result.url)

        if not is_allowed_host(hostname, allowed_roots):
            raise OffDomainRedirectError(
                "Redirected outside configured seed domains: "
                f"{result.url}"
            )

    return result


class ScopedRedirectMiddleware(RedirectMiddleware):
    """HTTP redirect middleware that refuses off-domain targets."""

    def process_response(self, request, response, spider=None):
        spider = spider or self.crawler.spider
        result = super().process_response(request, response)
        return _reject_off_domain_redirect(result, spider)


class ScopedMetaRefreshMiddleware(MetaRefreshMiddleware):
    """Meta-refresh redirect middleware that refuses off-domain targets."""

    def process_response(self, request, response, spider=None):
        spider = spider or self.crawler.spider
        result = super().process_response(request, response)
        return _reject_off_domain_redirect(result, spider)


# ============================================================
# 4. POSTGRESQL FRONTIER
# ============================================================

class CrawlFrontier:

    async def enqueue_urls(self, urls, allowed_roots, default_delay):
        """
        Insert newly discovered URLs.

        Existing URLs are not reset to pending. This prevents
        repeatedly crawling already completed pages.
        """
        rows = []
        domains = set()

        for url, depth, priority in urls:
            url = normalize_url(url)

            if not url:
                continue

            domain = get_hostname(url)

            if not is_allowed_host(domain, allowed_roots):
                continue

            if should_skip_url(url):
                continue

            rows.append((url, domain, depth, priority))
            domains.add(domain)

        if not rows:
            return 0

        inserted = 0

        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                # Upsert domains in sorted order to avoid deadlocks
                # between concurrent workers.
                for domain in sorted(domains):
                    await cursor.execute(
                        """
                        INSERT INTO crawl_domains (
                            domain,
                            minimum_delay_seconds
                        )
                        VALUES (%s, %s)
                        ON CONFLICT (domain)
                        DO UPDATE SET
                            minimum_delay_seconds =
                                EXCLUDED.minimum_delay_seconds
                        WHERE crawl_domains.minimum_delay_seconds
                              IS DISTINCT FROM EXCLUDED.minimum_delay_seconds;
                        """,
                        (domain, default_delay)
                    )

                for url, domain, depth, priority in rows:
                    await cursor.execute(
                        """
                        INSERT INTO crawl_frontier (
                            url,
                            domain,
                            depth,
                            priority
                        )
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (url) DO NOTHING
                        RETURNING id;
                        """,
                        (url, domain, depth, priority)
                    )

                    if await cursor.fetchone():
                        inserted += 1

        return inserted

    async def recover_expired_leases(self):
        """
        Requeue (or fail) URLs whose workers disappeared before completion.

        Each recovery counts as an attempt so that a URL which reliably
        crashes or times out its worker eventually ends up in 'failed'
        instead of being retried forever.
        """
        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE crawl_frontier
                    SET
                        retry_count = retry_count + 1,
                        status = CASE
                            WHEN retry_count < %s THEN 'pending'
                            ELSE 'failed'
                        END,
                        next_crawl_at = CASE
                            WHEN retry_count < %s THEN
                                NOW() + make_interval(
                                    secs => LEAST(
                                        %s::double precision,
                                        %s::double precision
                                        * POWER(2, LEAST(retry_count, 16))
                                    )
                                )
                            ELSE next_crawl_at
                        END,
                        lease_expires_at = NULL,
                        last_error = CASE
                            WHEN last_error IS NULL OR last_error = '' THEN
                                'Recovered expired processing lease'
                            ELSE last_error || ' (lease expired)'
                        END
                    WHERE status = 'processing'
                      AND lease_expires_at < NOW()
                    RETURNING status;
                    """,
                    (
                        MAX_RETRIES,
                        MAX_RETRIES,
                        MAX_RETRY_BACKOFF_SECONDS,
                        RETRY_BASE_DELAY_SECONDS,
                    )
                )

                statuses = await cursor.fetchall()

        recovered = sum(1 for (status,) in statuses if status == "pending")
        exhausted = sum(1 for (status,) in statuses if status == "failed")

        if statuses:
            logging.warning(
                "Recovered %s URLs from expired leases (%s exhausted retries)",
                recovered,
                exhausted,
            )

        return recovered, exhausted

    async def claim_next_url(self, max_pages_per_domain):
        """
        Atomically claim one eligible URL.

        SKIP LOCKED prevents workers from claiming the same row.
        Domain scheduling prevents concurrent requests to the
        same hostname.
        """
        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:

                await cursor.execute(
                    """
                    SELECT
                        f.id,
                        f.url,
                        f.domain,
                        f.depth
                    FROM crawl_frontier f
                    JOIN crawl_domains d
                      ON d.domain = f.domain
                    WHERE f.status = 'pending'
                      AND f.next_crawl_at <= NOW()
                      AND d.next_allowed_at <= NOW()

                      AND NOT EXISTS (
                          SELECT 1
                          FROM crawl_frontier active
                          WHERE active.domain = f.domain
                            AND active.status = 'processing'
                      )

                      AND (
                          SELECT COUNT(*)
                          FROM crawl_frontier completed
                          WHERE completed.domain = f.domain
                            AND completed.status IN ('crawled', 'failed')
                      ) < %s

                    ORDER BY
                        f.priority DESC,
                        f.discovered_at ASC

                    FOR UPDATE OF f, d SKIP LOCKED
                    LIMIT 1;
                    """,
                    (max_pages_per_domain,)
                )

                row = await cursor.fetchone()

                if not row:
                    return None

                frontier_id, url, domain, depth = row

                await cursor.execute(
                    """
                    UPDATE crawl_frontier
                    SET
                        status = 'processing',
                        lease_expires_at =
                            NOW() + make_interval(secs => %s)
                    WHERE id = %s;
                    """,
                    (LEASE_DURATION_SECONDS, frontier_id)
                )

                await cursor.execute(
                    """
                    UPDATE crawl_domains
                    SET next_allowed_at =
                        NOW() + (minimum_delay_seconds * INTERVAL '1 second')
                    WHERE domain = %s;
                    """,
                    (domain,)
                )

                return {
                    "id": frontier_id,
                    "url": url,
                    "domain": domain,
                    "depth": depth,
                }

    async def _apply_failed_state(
        self,
        cursor,
        frontier_id,
        error,
        retryable=True,
    ):
        """
        Retry transient failures with increasing delays.
        Permanent failures (or exhausted retries) end in 'failed'.
        """
        await cursor.execute(
            """
            SELECT retry_count
            FROM crawl_frontier
            WHERE id = %s
            FOR UPDATE;
            """,
            (frontier_id,)
        )

        row = await cursor.fetchone()

        if not row:
            return

        retry_count = row[0]
        safe_error = (sanitize_text(error) or "Unknown error")[:2000]

        should_retry = (
            retryable and retry_count < MAX_RETRIES
        )

        if should_retry:
            delay_seconds = min(
                MAX_RETRY_BACKOFF_SECONDS,
                RETRY_BASE_DELAY_SECONDS * (2 ** retry_count)
            )

            await cursor.execute(
                """
                UPDATE crawl_frontier
                SET
                    status = 'pending',
                    retry_count = retry_count + 1,
                    next_crawl_at =
                        NOW() + make_interval(secs => %s),
                    lease_expires_at = NULL,
                    last_error = %s
                WHERE id = %s;
                """,
                (delay_seconds, safe_error, frontier_id)
            )
        else:
            await cursor.execute(
                """
                UPDATE crawl_frontier
                SET
                    status = 'failed',
                    retry_count = retry_count + 1,
                    lease_expires_at = NULL,
                    last_error = %s
                WHERE id = %s;
                """,
                (safe_error, frontier_id)
            )

    async def mark_failed(self, frontier_id, error, retryable=True):
        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await self._apply_failed_state(
                    cursor, frontier_id, error, retryable
                )

    async def record_http_failure(
        self,
        frontier_id,
        url,
        status,
        error,
        retryable=False
    ):
        safe_error = (sanitize_text(error) or "")[:2000]

        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await self._apply_failed_state(
                    cursor, frontier_id, error, retryable
                )

                await cursor.execute(
                    """
                    INSERT INTO crawl_history (
                        requested_url,
                        http_status,
                        error_message
                    )
                    VALUES (%s, %s, %s);
                    """,
                    (sanitize_text(url), status, safe_error)
                )

    async def record_failed_attempt(
        self,
        frontier_id,
        url,
        error,
        retryable=True
    ):
        safe_error = (sanitize_text(error) or "Unknown error")[:2000]

        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await self._apply_failed_state(
                    cursor, frontier_id, error, retryable
                )

                await cursor.execute(
                    """
                    INSERT INTO crawl_history (
                        requested_url,
                        error_message
                    )
                    VALUES (%s, %s);
                    """,
                    (sanitize_text(url), safe_error)
                )

    async def mark_crawled(self, frontier_id):
        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE crawl_frontier
                    SET
                        status = 'crawled',
                        last_crawled_at = NOW(),
                        lease_expires_at = NULL,
                        last_error = NULL
                    WHERE id = %s;
                    """,
                    (frontier_id,)
                )

    async def mark_deferred(self, frontier_id, reason):
        safe_reason = (sanitize_text(reason) or "Deferred")[:2000]

        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE crawl_frontier
                    SET
                        status = 'deferred',
                        lease_expires_at = NULL,
                        last_error = %s
                    WHERE id = %s;
                    """,
                    (safe_reason, frontier_id)
                )

    async def record_domain_error(self, domain, retry_after_seconds=None):
        """
        Increment the domain's consecutive error count and push out its
        next_allowed_at with exponential backoff (or Retry-After, if larger).
        """
        if not domain:
            return None

        retry_after = max(0.0, float(retry_after_seconds or 0))

        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE crawl_domains
                    SET
                        consecutive_errors = consecutive_errors + 1,
                        next_allowed_at = GREATEST(
                            next_allowed_at,
                            NOW() + make_interval(secs => GREATEST(
                                LEAST(
                                    %s::double precision,
                                    %s::double precision
                                    * POWER(2, LEAST(consecutive_errors, 16))
                                ),
                                %s::double precision
                            ))
                        )
                    WHERE domain = %s
                    RETURNING consecutive_errors, next_allowed_at;
                    """,
                    (
                        DOMAIN_ERROR_COOLDOWN_MAX_SECONDS,
                        DOMAIN_ERROR_COOLDOWN_BASE_SECONDS,
                        retry_after,
                        domain,
                    )
                )

                row = await cursor.fetchone()

        if row:
            logging.warning(
                "Domain %s error streak=%s; cooling down until %s",
                domain,
                row[0],
                row[1],
            )

        return row

    async def reset_domain_errors(self, domain):
        if not domain:
            return

        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE crawl_domains
                    SET consecutive_errors = 0
                    WHERE domain = %s
                      AND consecutive_errors > 0;
                    """,
                    (domain,)
                )

    async def has_pending_work(self, max_pages_per_domain):
        """
        True when there is at least one pending frontier URL whose domain
        has not reached its page cap. Such work might be delayed by
        next_crawl_at / next_allowed_at, so workers should not treat it
        as idle.
        """
        async with (await get_pool()).connection() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM crawl_frontier f
                        JOIN crawl_domains d
                          ON d.domain = f.domain
                        WHERE f.status = 'pending'
                          AND (
                              SELECT COUNT(*)
                              FROM crawl_frontier completed
                              WHERE completed.domain = f.domain
                                AND completed.status IN ('crawled', 'failed')
                          ) < %s
                    );
                    """,
                    (max_pages_per_domain,)
                )

                row = await cursor.fetchone()

        return bool(row and row[0])


# ============================================================
# 5. CONTENT EXTRACTION
# ============================================================

def extract_page_content(response):
    soup = BeautifulSoup(response.text, "html.parser")

    title = None

    if soup.title:
        title = sanitize_text(soup.title.get_text(strip=True)) or None

    description = soup.find(
        "meta",
        attrs={"name": "description"}
    )

    meta_description = None

    if description:
        content = description.get("content")
        if content:
            meta_description = sanitize_text(content.strip()) or None

    for element in soup([
        "script", "style", "noscript", "svg",
        "iframe", "template"
    ]):
        element.decompose()

    body = soup.body or soup

    extracted_text = body.get_text(
        separator=" ",
        strip=True
    )

    extracted_text = sanitize_text(" ".join(extracted_text.split()))

    html_hash = hashlib.sha256(response.body).hexdigest()

    return {
        "page_title": title,
        "meta_description": meta_description,
        "extracted_text": extracted_text,
        "html_hash": html_hash,
    }


def looks_like_javascript_shell(response, extracted_text):
    """
    Conservative heuristic.

    A short page containing an empty application root and
    multiple scripts is a candidate for browser rendering.
    """
    if len(extracted_text) > 500:
        return False

    soup = BeautifulSoup(response.text, "html.parser")

    scripts = soup.find_all("script")

    app_root = (
        soup.find(id="root")
        or soup.find(id="app")
        or soup.find(id="__next")
        or soup.find(id="__nuxt")
    )

    root_text = (
        app_root.get_text(strip=True)
        if app_root else ""
    )

    if app_root and len(root_text) < 100 and scripts:
        return True

    return len(extracted_text) < 120 and len(scripts) >= 3


# ============================================================
# 6. POSTGRESQL ITEM PIPELINE
# ============================================================

class PostgresPipeline:

    async def open_spider(self, spider=None):
        await get_pool()
        logging.info("Connected to PostgreSQL (connection pool ready)")

    async def close_spider(self, spider=None):
        await close_pool()
        logging.info("PostgreSQL connection pool closed")

    async def process_item(self, item, spider=None):
        frontier = CrawlFrontier()

        frontier_id = item["frontier_id"]
        url = item["url"]
        http_status = item.get("http_status")
        error_message = sanitize_text(item.get("error_message"))

        try:
            async with (await get_pool()).connection() as conn:
                async with conn.cursor() as cursor:

                    page_id = None

                    if item.get("is_html") and 200 <= http_status < 400:

                        await cursor.execute(
                            """
                            INSERT INTO pages (
                                url,
                                final_url,
                                domain,
                                http_status,
                                page_title,
                                meta_description,
                                extracted_text,
                                html_hash,
                                content_type,
                                content_length,
                                fetched_at,
                                updated_at
                            )
                            VALUES (
                                %(url)s,
                                %(final_url)s,
                                %(domain)s,
                                %(http_status)s,
                                %(page_title)s,
                                %(meta_description)s,
                                %(extracted_text)s,
                                %(html_hash)s,
                                %(content_type)s,
                                %(content_length)s,
                                NOW(),
                                NOW()
                            )
                            ON CONFLICT (url)
                            DO UPDATE SET
                                final_url = EXCLUDED.final_url,
                                domain = EXCLUDED.domain,
                                http_status = EXCLUDED.http_status,
                                page_title = EXCLUDED.page_title,
                                meta_description = EXCLUDED.meta_description,
                                extracted_text = EXCLUDED.extracted_text,
                                html_hash = EXCLUDED.html_hash,
                                content_type = EXCLUDED.content_type,
                                content_length = EXCLUDED.content_length,
                                fetched_at = NOW(),
                                updated_at = NOW()
                            RETURNING id;
                            """,
                            {
                                "url": url,
                                "final_url": item["final_url"],
                                "domain": item["domain"],
                                "http_status": http_status,
                                "page_title": sanitize_text(
                                    item.get("page_title")
                                ),
                                "meta_description": sanitize_text(
                                    item.get("meta_description")
                                ),
                                "extracted_text": sanitize_text(
                                    item.get("extracted_text")
                                ),
                                "html_hash": item.get("html_hash"),
                                "content_type": sanitize_text(
                                    item.get("content_type")
                                ),
                                "content_length": item.get("content_length"),
                            }
                        )

                        page_row = await cursor.fetchone()
                        page_id = page_row[0] if page_row else None

                        for link in item.get("links", []):
                            await cursor.execute(
                                """
                                INSERT INTO page_links (
                                    source_page_id,
                                    target_url,
                                    anchor_text
                                )
                                VALUES (%s, %s, %s)
                                ON CONFLICT (
                                    source_page_id,
                                    target_url
                                )
                                DO UPDATE SET
                                    anchor_text = EXCLUDED.anchor_text;
                                """,
                                (
                                    page_id,
                                    link["url"],
                                    sanitize_text(link.get("anchor_text"))
                                )
                            )

                    await cursor.execute(
                        """
                        INSERT INTO crawl_history (
                            page_id,
                            requested_url,
                            http_status,
                            response_time_ms,
                            error_message
                        )
                        VALUES (%s, %s, %s, %s, %s);
                        """,
                        (
                            page_id,
                            url,
                            http_status,
                            item.get("response_time_ms"),
                            error_message
                        )
                    )

                    if 200 <= http_status < 400:
                        await cursor.execute(
                            """
                            UPDATE crawl_frontier
                            SET
                                status = 'crawled',
                                last_crawled_at = NOW(),
                                lease_expires_at = NULL,
                                last_error = NULL
                            WHERE id = %s;
                            """,
                            (frontier_id,)
                        )
                    else:
                        await cursor.execute(
                            """
                            UPDATE crawl_frontier
                            SET
                                status = 'failed',
                                lease_expires_at = NULL,
                                last_error = %s
                            WHERE id = %s;
                            """,
                            (
                                error_message
                                or f"HTTP status {http_status}",
                                frontier_id
                            )
                        )

            logging.info(
                "Stored page: %s | HTTP %s",
                url,
                http_status
            )

            return item

        except Exception as exc:
            logging.exception(
                "Failed to persist page: %s (frontier_id=%s)",
                url,
                frontier_id,
            )

            # Do not leave the frontier row stuck in 'processing' until its
            # lease expires; record the failure (with retry accounting) now.
            try:
                await frontier.record_failed_attempt(
                    frontier_id,
                    url,
                    f"Persistence error: {exc!r}",
                    retryable=True,
                )
            except Exception:
                logging.exception(
                    "Could not record persistence failure for "
                    "frontier_id=%s",
                    frontier_id,
                )

            raise DropItem(
                f"Failed to persist item for {url}: {exc}"
            ) from exc


# ============================================================
# 7. SPIDER
# ============================================================

class WebCrawler(scrapy.Spider):

    name = "web_crawler"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.seed_urls = []
        self.allowed_roots = set()
        self.allowed_domains = []

        self.frontier = CrawlFrontier()

        self.active_requests = 0
        self.pages_processed = 0

    def _release_slot(self):
        self.active_requests = max(0, self.active_requests - 1)
        self.pages_processed += 1

    async def _load_seed_urls(self):
        seeds = await get_seed_urls()

        if not seeds:
            raise ValueError(
                "No enabled seed URLs configured. "
                "Add rows to the crawl_sources table."
            )

        normalized_seeds = []

        for seed in seeds:
            normalized = normalize_url(seed)

            if not normalized:
                raise ValueError(f"Invalid seed URL: {seed}")

            normalized_seeds.append(normalized)

        self.seed_urls = list(dict.fromkeys(normalized_seeds))

        self.allowed_roots = {
            get_seed_root(get_hostname(url))
            for url in self.seed_urls
        }

        ALLOWED_HOST_ROOTS.clear()
        ALLOWED_HOST_ROOTS.update(self.allowed_roots)

        self.allowed_domains = list(self.allowed_roots)

        self.logger.info(
            "Seed URLs: %s",
            self.seed_urls
        )

        self.logger.info(
            "Allowed host roots: %s",
            sorted(self.allowed_roots)
        )

    async def start(self):
        """
        Seed the database, recover abandoned work, then continuously
        claim eligible URLs from PostgreSQL.
        """
        await self._load_seed_urls()

        await self.frontier.enqueue_urls(
            [
                (url, 0, 100)
                for url in self.seed_urls
            ],
            self.allowed_roots,
            DOMAIN_DELAY_SECONDS
        )

        await self.frontier.recover_expired_leases()

        last_recovery = time.monotonic()
        idle_since = None

        while self.pages_processed < MAX_PAGES_PER_RUN:

            now = time.monotonic()

            if now - last_recovery >= LEASE_RECOVERY_INTERVAL_SECONDS:
                try:
                    await self.frontier.recover_expired_leases()
                except Exception:
                    self.logger.exception(
                        "Periodic expired-lease recovery failed"
                    )
                last_recovery = now

            if (
                self.active_requests < CONCURRENT_REQUESTS
                and self.pages_processed + self.active_requests
                < MAX_PAGES_PER_RUN
            ):
                try:
                    claimed = await self.frontier.claim_next_url(
                        MAX_PAGES_PER_DOMAIN
                    )
                except Exception:
                    self.logger.exception(
                        "Failed to claim next URL from frontier"
                    )
                    claimed = None

                if claimed:
                    self.active_requests += 1
                    idle_since = None

                    yield scrapy.Request(
                        url=claimed["url"],
                        callback=self.parse,
                        errback=self.request_failed,
                        meta={
                            "frontier_id": claimed["id"],
                            "depth": claimed["depth"],
                            "handle_httpstatus_list": HANDLED_HTTP_STATUSES,
                            "is_start_request": False,
                        },
                        dont_filter=True
                    )

                    continue

            if self.active_requests == 0:
                try:
                    remaining = await self.frontier.has_pending_work(
                        MAX_PAGES_PER_DOMAIN
                    )
                except Exception:
                    self.logger.exception(
                        "Failed to inspect frontier state"
                    )
                    remaining = False

                if remaining:
                    # Work exists but is delayed (retry backoff, domain
                    # cooldown, or domain delay). Do not treat it as idle.
                    idle_since = None
                else:
                    if idle_since is None:
                        idle_since = time.monotonic()
                    elif (
                        time.monotonic() - idle_since
                        >= IDLE_SHUTDOWN_SECONDS
                    ):
                        self.logger.info(
                            "No eligible URLs. Stopping this run."
                        )
                        break
            else:
                idle_since = None

            await asyncio.sleep(FRONTIER_POLL_SECONDS)

        if self.pages_processed >= MAX_PAGES_PER_RUN:
            self.logger.info(
                "Reached MAX_PAGES_PER_RUN=%s. "
                "Remaining URLs are retained in the frontier.",
                MAX_PAGES_PER_RUN
            )

    async def parse(self, response):
        frontier_id = response.meta["frontier_id"]
        depth = response.meta["depth"]
        release_slot = True

        try:
            content_type = response.headers.get(
                "Content-Type", b""
            ).decode("latin-1").lower()

            self.logger.info(
                "Received response | URL: %s | Status: %s | "
                "Content-Type: %s",
                response.url,
                response.status,
                content_type
            )

            final_host = get_hostname(response.url)
            request_host = get_hostname(response.request.url)

            # Do not process pages reached through an off-domain redirect.
            if not is_allowed_host(final_host, self.allowed_roots):
                await self.frontier.mark_deferred(
                    frontier_id,
                    "Redirected outside configured seed domains"
                )
                return []

            if response.status >= 400:
                retryable = (
                    response.status in (408, 425, 429)
                    or response.status >= 500
                )

                await self.frontier.record_http_failure(
                    frontier_id,
                    response.request.url,
                    response.status,
                    f"HTTP {response.status}",
                    retryable=retryable
                )

                if retryable:
                    await self.frontier.record_domain_error(
                        request_host,
                        retry_after_seconds=parse_retry_after(
                            response.headers.get(b"Retry-After")
                        ),
                    )
                else:
                    await self.frontier.reset_domain_errors(
                        request_host
                    )

                return []

            await self.frontier.reset_domain_errors(request_host)

            response_time_ms = int(
                response.meta.get("download_latency", 0) * 1000
            )

            if "text/html" not in content_type:
                return [{
                    "frontier_id": frontier_id,
                    "url": response.request.url,
                    "final_url": response.url,
                    "domain": final_host,
                    "http_status": response.status,
                    "page_title": None,
                    "meta_description": None,
                    "extracted_text": None,
                    "html_hash": None,
                    "content_type": content_type,
                    "content_length": len(response.body),
                    "response_time_ms": response_time_ms,
                    "links": [],
                    "is_html": False,
                    "error_message": None,
                }]

            content = extract_page_content(response)

            # If the HTTP response looks like a JS shell, retry the
            # same URL using Playwright once.
            if (
                ENABLE_PLAYWRIGHT
                and not response.meta.get("playwright")
                and looks_like_javascript_shell(
                    response,
                    content["extracted_text"]
                )
            ):
                self.logger.info(
                    "Possible JavaScript shell. Retrying with browser: %s",
                    response.url
                )

                # Keep active_requests unchanged. The browser request
                # is still processing this frontier entry.
                release_slot = False

                return [scrapy.Request(
                    url=response.url,
                    callback=self.parse,
                    errback=self.request_failed,
                    dont_filter=True,
                    meta={
                        "frontier_id": frontier_id,
                        "depth": depth,
                        "handle_httpstatus_list": HANDLED_HTTP_STATUSES,
                        "playwright": True,
                        "is_start_request": False,
                    }
                )]

            links = []
            discovered_urls = []
            seen_links = set()

            if depth < MAX_CRAWL_DEPTH:
                for anchor in response.css("a"):
                    href = anchor.attrib.get("href")

                    if not href:
                        continue

                    absolute_url = response.urljoin(href)
                    normalized = normalize_url(absolute_url)

                    if not normalized:
                        continue

                    hostname = get_hostname(normalized)

                    if not is_allowed_host(
                        hostname,
                        self.allowed_roots
                    ):
                        continue

                    if should_skip_url(normalized):
                        continue

                    if normalized in seen_links:
                        continue

                    seen_links.add(normalized)

                    anchor_text = sanitize_text(
                        " ".join(anchor.css("::text").getall()).strip()
                    ) or ""

                    links.append({
                        "url": normalized,
                        "anchor_text": anchor_text[:500]
                    })

                    discovered_urls.append(
                        (normalized, depth + 1, 0)
                    )

            # Persist discovered URLs before yielding the page item.
            if discovered_urls:
                inserted = await self.frontier.enqueue_urls(
                    discovered_urls,
                    self.allowed_roots,
                    DOMAIN_DELAY_SECONDS
                )

                self.logger.info(
                    "Discovered %s links; inserted %s new URLs",
                    len(discovered_urls),
                    inserted
                )

            return [{
                "frontier_id": frontier_id,
                "url": response.request.url,
                "final_url": response.url,
                "domain": final_host,
                "http_status": response.status,
                "page_title": content["page_title"],
                "meta_description": content["meta_description"],
                "extracted_text": content["extracted_text"],
                "html_hash": content["html_hash"],
                "content_type": content_type,
                "content_length": len(response.body),
                "response_time_ms": response_time_ms,
                "links": links,
                "is_html": True,
                "error_message": None,
            }]

        except Exception as exc:
            self.logger.exception(
                "Error while processing response | URL: %s",
                response.url
            )

            try:
                await self.frontier.record_failed_attempt(
                    frontier_id,
                    response.request.url,
                    f"Spider error: {exc!r}",
                    retryable=True,
                )
            except Exception:
                self.logger.exception(
                    "Could not record processing error for frontier_id=%s",
                    frontier_id
                )

            return []

        finally:
            if release_slot:
                self._release_slot()

    async def request_failed(self, failure):
        request = failure.request
        frontier_id = request.meta.get("frontier_id")
        url = request.url

        error = sanitize_text(str(failure.value)) or (
            failure.value.__class__.__name__
        )

        self.logger.warning(
            "Request failed | URL: %s | Error: %s | frontier_id: %s",
            url,
            error,
            frontier_id
        )

        try:
            if frontier_id is None:
                return

            if failure.check(OffDomainRedirectError):
                await self.frontier.mark_deferred(
                    frontier_id,
                    "Redirected outside configured seed domains"
                )
            elif (
                failure.check(IgnoreRequest)
                and "robots.txt" in error.lower()
            ):
                await self.frontier.mark_deferred(
                    frontier_id,
                    "Request disallowed by robots.txt"
                )
            else:
                await self.frontier.record_failed_attempt(
                    frontier_id,
                    url,
                    error,
                    retryable=True
                )

                if not failure.check(IgnoreRequest):
                    await self.frontier.record_domain_error(
                        get_hostname(url)
                    )
        except Exception:
            self.logger.exception(
                "Failed to handle request failure for %s",
                url
            )
        finally:
            self._release_slot()


# ============================================================
# 8. MAIN
# ============================================================

def main():
    if not DB_CONFIG.get("password"):
        raise SystemExit(
            "DB_PASSWORD is not set. Configure it in the environment or .env."
        )

    if not os.getenv("USER_AGENT") and not CRAWLER_CONTACT:
        logging.warning(
            "No crawler contact configured. Set USER_AGENT (with a "
            "contact URL/email) or CRAWLER_CONTACT in .env."
        )

    settings = {
        "BOT_NAME": "my_research_crawler",

        "USER_AGENT": USER_AGENT,

        "ROBOTSTXT_OBEY": True,

        "CONCURRENT_REQUESTS": CONCURRENT_REQUESTS,
        "CONCURRENT_REQUESTS_PER_DOMAIN": 1,

        "DOWNLOAD_DELAY": 2,
        "DOWNLOAD_DELAY_JITTER": 0.5,

        "AUTOTHROTTLE_ENABLED": True,
        "AUTOTHROTTLE_START_DELAY": 2,
        "AUTOTHROTTLE_MAX_DELAY": 60,
        "AUTOTHROTTLE_TARGET_CONCURRENCY": 1.0,

        # Retries are owned by the PostgreSQL frontier (backoff,
        # Retry-After, per-domain cooldown) to avoid nested retries.
        "RETRY_ENABLED": False,

        "DOWNLOAD_TIMEOUT": 30,
        "DOWNLOAD_MAXSIZE": 5 * 1024 * 1024,
        "REDIRECT_MAX_TIMES": 5,

        "DOWNLOADER_MIDDLEWARES": {
            "scrapy.downloadermiddlewares.redirect.MetaRefreshMiddleware": None,
            "scrapy.downloadermiddlewares.redirect.RedirectMiddleware": None,
            ScopedMetaRefreshMiddleware: 580,
            ScopedRedirectMiddleware: 600,
        },

        "ITEM_PIPELINES": {
            PostgresPipeline: 300,
        },

        "LOG_LEVEL": "INFO",
        "TELNETCONSOLE_ENABLED": False,

        "TWISTED_REACTOR": (
            "twisted.internet.asyncioreactor.AsyncioSelectorReactor"
        ),
    }

    if ENABLE_PLAYWRIGHT:
        settings.update({
            "DOWNLOAD_HANDLERS": {
                "https": (
                    "scrapy_playwright.handler."
                    "ScrapyPlaywrightDownloadHandler"
                ),
                "http": (
                    "scrapy_playwright.handler."
                    "ScrapyPlaywrightDownloadHandler"
                ),
            },

            "PLAYWRIGHT_BROWSER_TYPE": "chromium",

            "PLAYWRIGHT_LAUNCH_OPTIONS": {
                "headless": True,
            },

            "PLAYWRIGHT_MAX_CONTEXTS": PLAYWRIGHT_MAX_CONTEXTS,

            "PLAYWRIGHT_MAX_PAGES_PER_CONTEXT": (
                PLAYWRIGHT_MAX_PAGES_PER_CONTEXT
            ),

            "PLAYWRIGHT_DEFAULT_NAVIGATION_TIMEOUT": 30000,

            "PLAYWRIGHT_ABORT_REQUEST": should_abort_browser_request,
        })

    process = CrawlerProcess(settings)

    process.crawl(WebCrawler)

    process.start()


if __name__ == "__main__":
    main()
