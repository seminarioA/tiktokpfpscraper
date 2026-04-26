-- Schema for TikTok PFP Scraper
-- Run this once against your Render PostgreSQL database before starting the worker.

CREATE TABLE IF NOT EXISTS accounts (
    username      TEXT PRIMARY KEY,
    last_checked  TIMESTAMPTZ,
    last_video_ts TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS videos (
    id        BIGSERIAL PRIMARY KEY,
    username  TEXT        NOT NULL,
    url       TEXT        NOT NULL UNIQUE,
    cover     TEXT        NOT NULL DEFAULT '',
    published TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS videos_username_idx ON videos (username);
CREATE INDEX IF NOT EXISTS videos_published_idx ON videos (published DESC);
