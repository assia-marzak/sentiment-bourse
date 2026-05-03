-- ═══════════════════════════════════════════════
--  init.sql — Initialisation du Data Warehouse
--  Projet : Sentiment Social → Performance Boursière
-- ═══════════════════════════════════════════════

-- Base Airflow séparée
CREATE DATABASE airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow TO admin;

-- ─── Schémas Médaillon ───
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ════════════════════════════════
--  BRONZE — Données brutes
-- ════════════════════════════════

CREATE TABLE IF NOT EXISTS bronze.social_posts (
    id              SERIAL PRIMARY KEY,
    source          VARCHAR(50)  NOT NULL,  -- 'reddit', 'twitter', 'news'
    platform_id     VARCHAR(255),           -- ID original de la plateforme
    title           TEXT,
    content         TEXT,
    author          VARCHAR(255),
    url             TEXT,
    published_at    TIMESTAMP,
    ticker          VARCHAR(20),            -- symbole boursier ex: AAPL, TSLA
    raw_json        JSONB,                  -- données brutes complètes
    ingested_at     TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.stock_prices (
    id              SERIAL PRIMARY KEY,
    ticker          VARCHAR(20)  NOT NULL,
    date            DATE         NOT NULL,
    open_price      NUMERIC(12,4),
    high_price      NUMERIC(12,4),
    low_price       NUMERIC(12,4),
    close_price     NUMERIC(12,4),
    volume          BIGINT,
    ingested_at     TIMESTAMP DEFAULT NOW(),
    UNIQUE(ticker, date)
);

-- ════════════════════════════════
--  SILVER — Données nettoyées + sentiment
-- ════════════════════════════════

CREATE TABLE IF NOT EXISTS silver.social_posts_clean (
    id              SERIAL PRIMARY KEY,
    bronze_id       INT REFERENCES bronze.social_posts(id),
    source          VARCHAR(50),
    title           TEXT,
    content_clean   TEXT,           -- HTML supprimé, texte normalisé
    author          VARCHAR(255),
    url             TEXT,
    published_at    TIMESTAMP,
    ticker          VARCHAR(20),
    language        VARCHAR(10),    -- 'en', 'fr', 'ar'
    -- Scores de sentiment (modèle FinBERT ou VADER)
    sentiment_label VARCHAR(20),    -- 'positive', 'negative', 'neutral'
    sentiment_score NUMERIC(5,4),   -- entre -1 et +1
    processed_at    TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.stock_prices_clean (
    id              SERIAL PRIMARY KEY,
    bronze_id       INT REFERENCES bronze.stock_prices(id),
    ticker          VARCHAR(20),
    date            DATE,
    close_price     NUMERIC(12,4),
    daily_return    NUMERIC(8,6),   -- (close_t - close_t-1) / close_t-1
    processed_at    TIMESTAMP DEFAULT NOW()
);

-- ════════════════════════════════
--  GOLD — Tables analytiques finales
-- ════════════════════════════════

CREATE TABLE IF NOT EXISTS gold.daily_sentiment_vs_stock (
    id                      SERIAL PRIMARY KEY,
    ticker                  VARCHAR(20)  NOT NULL,
    date                    DATE         NOT NULL,
    -- Métriques sentiment
    post_count              INT,
    avg_sentiment_score     NUMERIC(5,4),
    positive_count          INT,
    negative_count          INT,
    neutral_count           INT,
    -- Métriques boursières
    close_price             NUMERIC(12,4),
    daily_return            NUMERIC(8,6),
    -- Corrélation calculée
    sentiment_return_corr   NUMERIC(6,4),
    computed_at             TIMESTAMP DEFAULT NOW(),
    UNIQUE(ticker, date)
);

CREATE TABLE IF NOT EXISTS gold.top_mentioned_tickers (
    id          SERIAL PRIMARY KEY,
    ticker      VARCHAR(20),
    date        DATE,
    mention_count INT,
    avg_sentiment NUMERIC(5,4),
    computed_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.source_performance (
    id              SERIAL PRIMARY KEY,
    source          VARCHAR(50),
    ticker          VARCHAR(20),
    date            DATE,
    post_count      INT,
    avg_sentiment   NUMERIC(5,4),
    computed_at     TIMESTAMP DEFAULT NOW()
);

-- ─── Index pour les performances de requêtes ───
CREATE INDEX idx_social_ticker_date ON bronze.social_posts(ticker, published_at);
CREATE INDEX idx_stock_ticker_date  ON bronze.stock_prices(ticker, date);
CREATE INDEX idx_silver_sentiment   ON silver.social_posts_clean(ticker, published_at, sentiment_label);
CREATE INDEX idx_gold_daily         ON gold.daily_sentiment_vs_stock(ticker, date);
