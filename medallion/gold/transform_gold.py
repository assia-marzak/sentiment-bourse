"""
medallion/gold/transform_gold.py
─────────────────────────────────
Transformation Silver → Gold :
  Calcul des agrégats analytiques et corrélations
  sentiment social ↔ performance boursière.
"""

import os
import logging
from dotenv import load_dotenv
import psycopg2

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", 5432),
        dbname=os.getenv("POSTGRES_DB", "sentiment_dw"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


def compute_daily_sentiment_vs_stock(conn):
    """
    Table principale Gold :
    Pour chaque (ticker, date) → agrège sentiment + joint cours boursier.
    C'est la table qu'on utilisera pour le dashboard.
    """
    query = """
        INSERT INTO gold.daily_sentiment_vs_stock (
            ticker, date,
            post_count, avg_sentiment_score,
            positive_count, negative_count, neutral_count,
            close_price, daily_return
        )
        SELECT
            sp.ticker,
            DATE(sp.published_at)           AS date,
            COUNT(*)                        AS post_count,
            ROUND(AVG(sp.sentiment_score)::numeric, 4)  AS avg_sentiment_score,
            COUNT(*) FILTER (WHERE sp.sentiment_label = 'positive') AS positive_count,
            COUNT(*) FILTER (WHERE sp.sentiment_label = 'negative') AS negative_count,
            COUNT(*) FILTER (WHERE sp.sentiment_label = 'neutral')  AS neutral_count,
            st.close_price,
            st.daily_return
        FROM silver.social_posts_clean sp
        LEFT JOIN silver.stock_prices_clean st
            ON  st.ticker = sp.ticker
            AND st.date   = DATE(sp.published_at)
        WHERE sp.ticker IS NOT NULL
        GROUP BY sp.ticker, DATE(sp.published_at), st.close_price, st.daily_return
        ON CONFLICT (ticker, date) DO UPDATE SET
            post_count          = EXCLUDED.post_count,
            avg_sentiment_score = EXCLUDED.avg_sentiment_score,
            positive_count      = EXCLUDED.positive_count,
            negative_count      = EXCLUDED.negative_count,
            neutral_count       = EXCLUDED.neutral_count,
            close_price         = EXCLUDED.close_price,
            daily_return        = EXCLUDED.daily_return,
            computed_at         = NOW()
    """
    with conn.cursor() as cur:
        cur.execute(query)
        count = cur.rowcount
    conn.commit()
    log.info(f"Gold daily_sentiment_vs_stock — {count} lignes upsertées")
    return count


def compute_top_tickers(conn):
    """Top tickers les plus mentionnés sur les 7 derniers jours."""
    query = """
        INSERT INTO gold.top_mentioned_tickers (ticker, date, mention_count, avg_sentiment)
        SELECT
            ticker,
            CURRENT_DATE AS date,
            COUNT(*)     AS mention_count,
            ROUND(AVG(sentiment_score)::numeric, 4) AS avg_sentiment
        FROM silver.social_posts_clean
        WHERE ticker IS NOT NULL
          AND published_at >= NOW() - INTERVAL '7 days'
        GROUP BY ticker
        ORDER BY mention_count DESC
        ON CONFLICT DO NOTHING
    """
    with conn.cursor() as cur:
        cur.execute(query)
        count = cur.rowcount
    conn.commit()
    log.info(f"Gold top_tickers — {count} lignes insérées")
    return count


def compute_source_performance(conn):
    """Performance du sentiment par source (reddit vs news vs ...)."""
    query = """
        INSERT INTO gold.source_performance (source, ticker, date, post_count, avg_sentiment)
        SELECT
            source,
            ticker,
            DATE(published_at) AS date,
            COUNT(*) AS post_count,
            ROUND(AVG(sentiment_score)::numeric, 4) AS avg_sentiment
        FROM silver.social_posts_clean
        WHERE ticker IS NOT NULL
        GROUP BY source, ticker, DATE(published_at)
        ON CONFLICT DO NOTHING
    """
    with conn.cursor() as cur:
        cur.execute(query)
        count = cur.rowcount
    conn.commit()
    log.info(f"Gold source_performance — {count} lignes insérées")
    return count


def run_gold_transformation():
    log.info("=== Transformation Gold ===")
    conn = get_db_connection()
    compute_daily_sentiment_vs_stock(conn)
    compute_top_tickers(conn)
    compute_source_performance(conn)
    conn.close()
    log.info("=== Gold terminé ===")


if __name__ == "__main__":
    run_gold_transformation()
