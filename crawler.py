
import os
import sys
import time
import asyncio
import hashlib
import logging

from urllib.parse import urlsplit, urldefrag

import scrapy
import psycopg

from bs4 import BeautifulSoup
from dotenv import load_dotenv
from scrapy.crawler import CrawlerProcess
from scrapy.exceptions import IgnoreRequest
from scrapy_playwright.handler import ScrapyPlaywrightDownloadHandler
from w3lib.url import canonicalize_url


# ============================================================
# 1. CONFIGURATION
# ============================================================

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

def get_seed_urls():
    with psycopg.connect(DB_CONNECTION_STRING) as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT source_url
                FROM crawl_sources
                WHERE enabled = TRUE
                ORDER BY id;
            """)

            return [row[0] for row in cursor.fetchall()]

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "dbname": os.getenv("DB_NAME", "crawler_db"),
    "user": os.getenv("DB_USER", "crawler"),
    "password": os.getenv("DB_PASSWORD"),
}

DB_CONNECTION_STRING = (
    f"host={os.getenv('DB_HOST', 'localhost')} "
    f"port={os.getenv('DB_PORT', '5432')} "
    f"dbname={os.getenv('DB_NAME', 'crawler_db')} "
    f"user={os.getenv('DB_USER', 'crawler')} "
    f"password={os.getenv('DB_PASSWORD')}"
)


SEED_URLS = get_seed_urls()

MAX_PAGES_PER_RUN = int(os.getenv("MAX_PAGES_PER_RUN", 500))
MAX_PAGES_PER_DOMAIN = int(os.getenv("MAX_PAGES_PER_DOMAIN", 200))
MAX_CRAWL_DEPTH = int(os.getenv("MAX_CRAWL_DEPTH", 3))

DOMAIN_DELAY_SECONDS = float(os.getenv("DOMAIN_DELAY_SECONDS", 5))
FRONTIER_POLL_SECONDS = float(os.getenv("FRONTIER_POLL_SECONDS", 2))
IDLE_SHUTDOWN_SECONDS = int(os.getenv("IDLE_SHUTDOWN_SECONDS", 20))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", 2))

ENABLE_PLAYWRIGHT = (
    os.getenv("ENABLE_PLAYWRIGHT", "true").lower() == "true"
)

PLAYWRIGHT_MAX_CONTEXTS = int(
    os.getenv("PLAYWRIGHT_MAX_CONTEXTS", 2)
)

PLAYWRIGHT_MAX_PAGES_PER_CONTEXT = int(
    os.getenv("PLAYWRIGHT_MAX_PAGES_PER_CONTEXT", 2)
)

USER_AGENT = (
    "MyResearchCrawler/0.2 (+mailto:YOUR_EMAIL@example.com)"
)

# Common assets that are not useful as HTML pages.
SKIPPED_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".svg",
    ".ico", ".mp3", ".mp4", ".avi", ".mov", ".webm",
    ".woff", ".woff2", ".ttf", ".eot",
    ".zip", ".gz", ".rar", ".7z",
}


# ============================================================
# 2. URL UTILITIES
# ============================================================

ALLOWED_HOST_ROOTS = set()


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


# ============================================================
# 3. POSTGRESQL FRONTIER
# ============================================================

class CrawlFrontier:

    def __init__(self):
        self.connection_config = DB_CONFIG

    def enqueue_urls(self, urls, allowed_roots, default_delay):
        """
        Insert newly discovered URLs.

        Existing URLs are not reset to pending. This prevents
        repeatedly crawling already completed pages.
        """
        inserted = 0

        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:

                for url, depth, priority in urls:
                    url = normalize_url(url)

                    if not url:
                        continue

                    domain = get_hostname(url)

                    if not is_allowed_host(domain, allowed_roots):
                        continue

                    if should_skip_url(url):
                        continue

                    cursor.execute(
                        """
                        INSERT INTO crawl_domains (
                            domain,
                            minimum_delay_seconds
                        )
                        VALUES (%s, %s)
                        ON CONFLICT (domain)
                        DO UPDATE SET
                            minimum_delay_seconds =
                                EXCLUDED.minimum_delay_seconds;
                        """,
                        (domain, default_delay)
                    )

                    cursor.execute(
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

                    if cursor.fetchone():
                        inserted += 1

        return inserted

    def recover_expired_leases(self):
        """
        Requeue URLs whose workers disappeared before completion.
        """
        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE crawl_frontier
                    SET
                        status = 'pending',
                        lease_expires_at = NULL,
                        next_crawl_at = NOW(),
                        last_error = COALESCE(
                            last_error,
                            'Recovered expired processing lease'
                        )
                    WHERE status = 'processing'
                      AND lease_expires_at < NOW();
                    """
                )

                recovered = cursor.rowcount

        if recovered:
            logging.warning(
                "Recovered %s URLs from expired leases",
                recovered
            )

    def claim_next_url(self, max_pages_per_domain):
        """
        Atomically claim one eligible URL.

        SKIP LOCKED prevents workers from claiming the same row.
        Domain scheduling prevents concurrent requests to the
        same hostname.
        """
        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:

                cursor.execute(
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

                row = cursor.fetchone()

                if not row:
                    return None

                frontier_id, url, domain, depth = row

                cursor.execute(
                    """
                    UPDATE crawl_frontier
                    SET
                        status = 'processing',
                        lease_expires_at =
                            NOW() + INTERVAL '5 minutes'
                    WHERE id = %s;
                    """,
                    (frontier_id,)
                )

                cursor.execute(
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

    def record_http_failure(
        self,
        frontier_id,
        url,
        status,
        error,
        retryable=False
    ):
        self.mark_failed(frontier_id, error, retryable)

        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO crawl_history (
                        requested_url,
                        http_status,
                        error_message
                    )
                    VALUES (%s, %s, %s);
                    """,
                    (url, status, error)
                )

    def mark_crawled(self, frontier_id):
        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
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

    def mark_deferred(self, frontier_id, reason):
        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE crawl_frontier
                    SET
                        status = 'deferred',
                        lease_expires_at = NULL,
                        last_error = %s
                    WHERE id = %s;
                    """,
                    (reason[:2000], frontier_id)
                )

    def mark_failed(self, frontier_id, error, retryable=True):
        """
        Retry transient failures with increasing delays.
        Permanent failures are left in failed state.
        """
        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT retry_count
                    FROM crawl_frontier
                    WHERE id = %s
                    FOR UPDATE;
                    """,
                    (frontier_id,)
                )

                row = cursor.fetchone()

                if not row:
                    return

                retry_count = row[0]
                should_retry = (
                    retryable and retry_count < MAX_RETRIES
                )

                if should_retry:
                    delay_seconds = min(
                        3600,
                        10 * (2 ** retry_count)
                    )

                    cursor.execute(
                        """
                        UPDATE crawl_frontier
                        SET
                            status = 'pending',
                            retry_count = retry_count + 1,
                            next_crawl_at =
                                NOW() + (%s * INTERVAL '1 second'),
                            lease_expires_at = NULL,
                            last_error = %s
                        WHERE id = %s;
                        """,
                        (delay_seconds, error[:2000], frontier_id)
                    )
                else:
                    cursor.execute(
                        """
                        UPDATE crawl_frontier
                        SET
                            status = 'failed',
                            retry_count = retry_count + 1,
                            lease_expires_at = NULL,
                            last_error = %s
                        WHERE id = %s;
                        """,
                        (error[:2000], frontier_id)
                    )

    def record_failed_attempt(
        self,
        frontier_id,
        url,
        error,
        retryable=True
    ):
        self.mark_failed(frontier_id, error, retryable)

        with psycopg.connect(**self.connection_config) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO crawl_history (
                        requested_url,
                        error_message
                    )
                    VALUES (%s, %s);
                    """,
                    (url, error[:2000])
                )


# ============================================================
# 4. CONTENT EXTRACTION
# ============================================================

def extract_page_content(response):
    soup = BeautifulSoup(response.text, "html.parser")

    title = (
        soup.title.get_text(strip=True)
        if soup.title else None
    )

    description = soup.find(
        "meta",
        attrs={"name": "description"}
    )

    meta_description = (
        description.get("content", "").strip()
        if description else None
    )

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

    extracted_text = " ".join(extracted_text.split())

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
# 5. POSTGRESQL ITEM PIPELINE
# ============================================================

class PostgresPipeline:

    def open_spider(self):
        self.connection = psycopg.connect(**DB_CONFIG)
        logging.info("Connected to PostgreSQL")

    def close_spider(self):
        if hasattr(self, "connection"):
            self.connection.close()
            logging.info("PostgreSQL connection closed")

    def process_item(self, item):

        frontier_id = item["frontier_id"]
        url = item["url"]

        try:
            with self.connection.cursor() as cursor:

                page_id = None

                if item["is_html"] and 200 <= item["http_status"] < 400:

                    cursor.execute(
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
                        dict(item)
                    )

                    page_id = cursor.fetchone()[0]

                    for link in item["links"]:
                        cursor.execute(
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
                                link["anchor_text"]
                            )
                        )

                cursor.execute(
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
                        item["http_status"],
                        item["response_time_ms"],
                        item["error_message"]
                    )
                )

                if 200 <= item["http_status"] < 400:
                    cursor.execute(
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
                    cursor.execute(
                        """
                        UPDATE crawl_frontier
                        SET
                            status = 'failed',
                            lease_expires_at = NULL,
                            last_error = %s
                        WHERE id = %s;
                        """,
                        (
                            item["error_message"] or
                            f"HTTP status {item['http_status']}",
                            frontier_id
                        )
                    )

            self.connection.commit()

            logging.info(
                "Stored page: %s | HTTP %s",
                url,
                item["http_status"]
            )

            return item

        except Exception:
            self.connection.rollback()
            raise


# ============================================================
# 6. SPIDER
# ============================================================

class WebCrawler(scrapy.Spider):

    name = "web_crawler"

    def __init__(self):
        super().__init__()

        if not SEED_URLS:
            raise ValueError(
                "No seed URLs configured. Set CRAWL_SEED_URLS in .env"
            )

        normalized_seeds = []

        for seed in SEED_URLS:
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

        self.frontier = CrawlFrontier()

        self.active_requests = 0
        self.pages_processed = 0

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
        await asyncio.to_thread(
            self.frontier.enqueue_urls,
            [
                (url, 0, 100)
                for url in self.seed_urls
            ],
            self.allowed_roots,
            DOMAIN_DELAY_SECONDS
        )

        await asyncio.to_thread(
            self.frontier.recover_expired_leases
        )

        idle_since = None

        while self.pages_processed < MAX_PAGES_PER_RUN:

            if self.active_requests < 4:

                claimed = await asyncio.to_thread(
                    self.frontier.claim_next_url,
                    MAX_PAGES_PER_DOMAIN
                )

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
                            "handle_httpstatus_all": True,
                        },
                        dont_filter=True
                    )

                    continue

            if self.active_requests == 0:

                if idle_since is None:
                    idle_since = time.monotonic()

                elapsed = time.monotonic() - idle_since

                if elapsed >= IDLE_SHUTDOWN_SECONDS:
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

    def parse(self, response):

        frontier_id = response.meta["frontier_id"]
        depth = response.meta["depth"]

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

        # Do not process pages reached through an off-domain redirect.
        if not is_allowed_host(final_host, self.allowed_roots):

            self.frontier.mark_deferred(
                frontier_id,
                "Redirected outside configured seed domains"
            )

            self.active_requests -= 1
            return

        if response.status >= 400:

            retryable = (
                response.status in (408, 425, 429)
                or response.status >= 500
            )

            self.frontier.record_http_failure(
                frontier_id,
                response.request.url,
                response.status,
                f"HTTP {response.status}",
                retryable=retryable
            )

            self.active_requests -= 1
            self.pages_processed += 1
            return

        if "text/html" not in content_type:

            item = {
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
                "response_time_ms": int(
                    response.meta.get("download_latency", 0) * 1000
                ),
                "links": [],
                "is_html": False,
                "error_message": None,
            }

            yield item

            self.active_requests -= 1
            self.pages_processed += 1
            return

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

            yield scrapy.Request(
                url=response.url,
                callback=self.parse,
                errback=self.request_failed,
                dont_filter=True,
                meta={
                    "frontier_id": frontier_id,
                    "depth": depth,
                    "handle_httpstatus_all": True,
                    "playwright": True,
                }
            )

            # Keep active_requests unchanged. The browser request
            # is still processing this frontier entry.
            return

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

                anchor_text = " ".join(
                    anchor.css("::text").getall()
                ).strip()

                links.append({
                    "url": normalized,
                    "anchor_text": anchor_text[:500]
                })

                discovered_urls.append(
                    (normalized, depth + 1, 0)
                )

        # Persist discovered URLs before yielding the page item.
        if discovered_urls:
            inserted = self.frontier.enqueue_urls(
                discovered_urls,
                self.allowed_roots,
                DOMAIN_DELAY_SECONDS
            )

            self.logger.info(
                "Discovered %s links; inserted %s new URLs",
                len(discovered_urls),
                inserted
            )

        item = {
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
            "response_time_ms": int(
                response.meta.get("download_latency", 0) * 1000
            ),
            "links": links,
            "is_html": True,
            "error_message": None,
        }

        yield item

        self.active_requests -= 1
        self.pages_processed += 1

    def request_failed(self, failure):

        request = failure.request

        frontier_id = request.meta.get("frontier_id")
        url = request.url

        error = str(failure.value)

        self.logger.warning(
            "Request failed | URL: %s | Error: %s",
            url,
            error
        )

        # Robots.txt denials should not be retried.
        is_robots_denial = (
            failure.check(IgnoreRequest)
            and "robots.txt" in error.lower()
        )

        if is_robots_denial:
            self.frontier.mark_deferred(
                frontier_id,
                "Request disallowed by robots.txt"
            )

        else:
            self.frontier.record_failed_attempt(
                frontier_id,
                url,
                error,
                retryable=True
            )

        self.active_requests -= 1
        self.pages_processed += 1


# ============================================================
# 7. MAIN
# ============================================================

def main():

    settings = {
        "BOT_NAME": "my_research_crawler",

        "USER_AGENT": USER_AGENT,

        "ROBOTSTXT_OBEY": True,

        "CONCURRENT_REQUESTS": 4,
        "CONCURRENT_REQUESTS_PER_DOMAIN": 1,

        "DOWNLOAD_DELAY": 2,
        "DOWNLOAD_DELAY_JITTER": 0.5,

        "AUTOTHROTTLE_ENABLED": True,
        "AUTOTHROTTLE_START_DELAY": 2,
        "AUTOTHROTTLE_MAX_DELAY": 60,
        "AUTOTHROTTLE_TARGET_CONCURRENCY": 1.0,

        "RETRY_ENABLED": True,
        "RETRY_TIMES": 2,

        "DOWNLOAD_TIMEOUT": 30,
        "DOWNLOAD_MAXSIZE": 5 * 1024 * 1024,
        "REDIRECT_MAX_TIMES": 5,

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
