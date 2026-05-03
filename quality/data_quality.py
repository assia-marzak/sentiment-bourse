"""
quality/data_quality.py
────────────────────────
Tests de qualité des données sur les 3 couches (Bronze, Silver, Gold).
Vérifie : complétude, cohérence, validité.
"""

import os
import logging
from datetime import datetime, timedelta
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


def run_check(conn, name: str, query: str, threshold: float = 0.0,
              severity: str = "warning") -> dict:
    """
    Exécute un test de qualité.
    Le test passe si le COUNT retourné est <= threshold.
    """
    with conn.cursor() as cur:
        cur.execute(query)
        count = cur.fetchone()[0]

    passed = count <= threshold
    result = {
        "test": name,
        "count": count,
        "threshold": threshold,
        "passed": passed,
        "severity": severity,
        "checked_at": datetime.utcnow().isoformat(),
    }
    status = "✅ PASS" if passed else f"❌ FAIL ({severity})"
    log.info(f"{status} | {name} : {count} anomalies détectées")
    return result


def run_all_checks() -> list[dict]:
    conn = get_db_connection()
    results = []

    # ════════════════════════════════
    #  BRONZE — Complétude
    # ════════════════════════════════

    results.append(run_check(
        conn,
        name="bronze.posts_sans_titre",
        query="SELECT COUNT(*) FROM bronze.social_posts WHERE title IS NULL OR title = ''",
        threshold=50,
        severity="warning",
    ))

    results.append(run_check(
        conn,
        name="bronze.posts_sans_date",
        query="SELECT COUNT(*) FROM bronze.social_posts WHERE published_at IS NULL",
        threshold=0,
        severity="critical",
    ))

    results.append(run_check(
        conn,
        name="bronze.posts_contenu_trop_court",
        query="""
            SELECT COUNT(*) FROM bronze.social_posts
            WHERE content IS NULL OR LENGTH(content) < 20
        """,
        threshold=200,
        severity="warning",
    ))

    results.append(run_check(
        conn,
        name="bronze.stocks_prix_negatif",
        query="SELECT COUNT(*) FROM bronze.stock_prices WHERE close_price <= 0",
        threshold=0,
        severity="critical",
    ))

    results.append(run_check(
        conn,
        name="bronze.stocks_volume_zero",
        query="SELECT COUNT(*) FROM bronze.stock_prices WHERE volume = 0",
        threshold=5,
        severity="warning",
    ))

    # ════════════════════════════════
    #  SILVER — Cohérence + Validité
    # ════════════════════════════════

    results.append(run_check(
        conn,
        name="silver.sentiment_score_hors_range",
        query="""
            SELECT COUNT(*) FROM silver.social_posts_clean
            WHERE sentiment_score < -1 OR sentiment_score > 1
        """,
        threshold=0,
        severity="critical",
    ))

    results.append(run_check(
        conn,
        name="silver.sentiment_label_invalide",
        query="""
            SELECT COUNT(*) FROM silver.social_posts_clean
            WHERE sentiment_label NOT IN ('positive', 'negative', 'neutral')
        """,
        threshold=0,
        severity="critical",
    ))

    results.append(run_check(
        conn,
        name="silver.posts_langue_inconnue",
        query="""
            SELECT COUNT(*) FROM silver.social_posts_clean
            WHERE language = 'unknown' OR language IS NULL
        """,
        threshold=100,
        severity="warning",
    ))

    # ════════════════════════════════
    #  GOLD — Fraîcheur des données
    # ════════════════════════════════

    results.append(run_check(
        conn,
        name="gold.donnees_pas_mises_a_jour_depuis_2h",
        query="""
            SELECT COUNT(*) FROM (
                SELECT 1 WHERE NOT EXISTS (
                    SELECT 1 FROM gold.daily_sentiment_vs_stock
                    WHERE computed_at >= NOW() - INTERVAL '2 hours'
                )
            ) AS check_result
        """,
        threshold=0,
        severity="critical",
    ))

    conn.close()

    # Résumé
    passed = sum(1 for r in results if r["passed"])
    log.info(f"=== Qualité : {passed}/{len(results)} tests passés ===")
    return results


if __name__ == "__main__":
    results = run_all_checks()
    for r in results:
        status = "✅" if r["passed"] else "❌"
        print(f"{status} {r['test']} : {r['count']} anomalies")
