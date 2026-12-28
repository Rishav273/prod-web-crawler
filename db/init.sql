
-- =========================================
-- 1. PAGES
-- =========================================

CREATE TABLE IF NOT EXISTS pages (
    id BIGSERIAL PRIMARY KEY,

    url TEXT UNIQUE NOT NULL,
    final_url TEXT,
    domain TEXT NOT NULL,

    http_status INTEGER,

    page_title TEXT,
    meta_description TEXT,
    extracted_text TEXT,

    html_hash VARCHAR(64),

    content_type TEXT,
    content_length BIGINT,

    fetched_at TIMESTAMPTZ DEFAULT NOW(),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);


CREATE INDEX IF NOT EXISTS idx_pages_domain
ON pages(domain);

CREATE INDEX IF NOT EXISTS idx_pages_fetched_at
ON pages(fetched_at);


-- =========================================
-- 2. PAGE LINKS
-- =========================================

CREATE TABLE IF NOT EXISTS page_links (
    id BIGSERIAL PRIMARY KEY,

    source_page_id BIGINT REFERENCES pages(id)
        ON DELETE CASCADE,

    target_url TEXT NOT NULL,
    anchor_text TEXT,

    discovered_at TIMESTAMPTZ DEFAULT NOW(),

    UNIQUE(source_page_id, target_url)
);


CREATE INDEX IF NOT EXISTS idx_page_links_target
ON page_links(target_url);


-- =========================================
-- 3. CRAWL HISTORY
-- =========================================

CREATE TABLE IF NOT EXISTS crawl_history (
    id BIGSERIAL PRIMARY KEY,

    page_id BIGINT REFERENCES pages(id)
        ON DELETE SET NULL,

    requested_url TEXT NOT NULL,

    http_status INTEGER,
    response_time_ms INTEGER,

    error_message TEXT,

    crawled_at TIMESTAMPTZ DEFAULT NOW()
);


CREATE INDEX IF NOT EXISTS idx_crawl_history_url
ON crawl_history(requested_url);

CREATE INDEX IF NOT EXISTS idx_crawl_history_date
ON crawl_history(crawled_at);


CREATE TABLE IF NOT EXISTS crawl_frontier (
    id BIGSERIAL PRIMARY KEY,
    url TEXT NOT NULL UNIQUE,
    domain TEXT NOT NULL,

    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN (
            'pending', 'processing', 'crawled',
            'failed', 'deferred'
        )),

    priority INTEGER NOT NULL DEFAULT 0,
    depth INTEGER NOT NULL DEFAULT 0,

    discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    next_crawl_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_crawled_at TIMESTAMPTZ,

    retry_count INTEGER NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS idx_frontier_ready
ON crawl_frontier (status, next_crawl_at, priority DESC);

CREATE INDEX IF NOT EXISTS idx_frontier_domain
ON crawl_frontier (domain, status);


CREATE TABLE IF NOT EXISTS crawl_domains (
    domain TEXT PRIMARY KEY,
    next_allowed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    minimum_delay_seconds NUMERIC NOT NULL DEFAULT 2,
    robots_checked_at TIMESTAMPTZ,
    robots_allowed BOOLEAN NOT NULL DEFAULT TRUE,
    consecutive_errors INTEGER NOT NULL DEFAULT 0
);


CREATE TABLE IF NOT EXISTS crawl_sources (
    id BIGSERIAL PRIMARY KEY,

    source_url TEXT NOT NULL UNIQUE,

    source_type TEXT NOT NULL
        CHECK (source_type IN (
            'url',
            'sitemap',
            'rss'
        )),

    enabled BOOLEAN NOT NULL DEFAULT TRUE,

    last_checked_at TIMESTAMPTZ,
    last_success_at TIMESTAMPTZ,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);