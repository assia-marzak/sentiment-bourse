"""
orchestration/dags/pipeline_sentiment_bourse.py
─────────────────────────────────────────────────
DAG Apache Airflow qui orchestre le pipeline complet :
  1. Scraping Reddit + News (batch toutes les heures)
  2. Scraping cours boursiers (Yahoo Finance)
  3. Transformation Silver (nettoyage + sentiment NLP)
  4. Transformation Gold (agrégats analytiques)
  5. Tests de qualité des données
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# ─── Arguments par défaut du DAG ───
default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ─── Définition du DAG ───
with DAG(
    dag_id="sentiment_bourse_pipeline",
    description="Pipeline complet : scraping social + bourse → sentiment → Gold",
    schedule_interval="0 * * * *",  # Toutes les heures
    default_args=default_args,
    catchup=False,
    tags=["sentiment", "bourse", "nlp"],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end")

    # ── Phase 1 : Scraping ──
    def task_scrape_reddit(**ctx):
        import sys
        sys.path.insert(0, "/opt/airflow/scrapers")
        from reddit_scraper import run_batch_scrape
        return run_batch_scrape(limit_per_sub=100)

    def task_scrape_news(**ctx):
        import sys
        sys.path.insert(0, "/opt/airflow/scrapers")
        from news_scraper import run_news_scrape
        return run_news_scrape()

    def task_scrape_stocks(**ctx):
        import sys
        sys.path.insert(0, "/opt/airflow/scrapers")
        from stock_scraper import run_batch_fetch
        # Incremental : seulement les 2 derniers jours
        return run_batch_fetch(days_back=2)

    scrape_reddit = PythonOperator(
        task_id="scrape_reddit",
        python_callable=task_scrape_reddit,
    )

    scrape_news = PythonOperator(
        task_id="scrape_news",
        python_callable=task_scrape_news,
    )

    scrape_stocks = PythonOperator(
        task_id="scrape_stocks",
        python_callable=task_scrape_stocks,
    )

    # ── Phase 2 : Transformation Silver ──
    def task_transform_silver(**ctx):
        import sys
        sys.path.insert(0, "/opt/airflow/medallion")
        from silver.transform_silver import process_bronze_batch, process_stock_prices
        n_posts  = process_bronze_batch(batch_size=500)
        n_stocks = process_stock_prices()
        return {"posts": n_posts, "stocks": n_stocks}

    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=task_transform_silver,
    )

    # ── Phase 3 : Transformation Gold ──
    def task_transform_gold(**ctx):
        import sys
        sys.path.insert(0, "/opt/airflow/medallion")
        from gold.transform_gold import run_gold_transformation
        run_gold_transformation()

    transform_gold = PythonOperator(
        task_id="transform_gold",
        python_callable=task_transform_gold,
    )

    # ── Phase 4 : Tests qualité ──
    def task_quality_checks(**ctx):
        import sys
        sys.path.insert(0, "/opt/airflow/quality")
        from data_quality import run_all_checks
        results = run_all_checks()
        # Fail le DAG si des erreurs critiques sont détectées
        critical_failures = [r for r in results if not r["passed"] and r["severity"] == "critical"]
        if critical_failures:
            raise ValueError(f"Qualité des données : {len(critical_failures)} tests critiques échoués")
        return results

    quality_checks = PythonOperator(
        task_id="quality_checks",
        python_callable=task_quality_checks,
    )

    # ─── Définition des dépendances (ordre d'exécution) ───
    #
    #  start
    #    ├── scrape_reddit ─┐
    #    ├── scrape_news   ─┤─→ transform_silver → transform_gold → quality_checks → end
    #    └── scrape_stocks ─┘
    #
    start >> [scrape_reddit, scrape_news, scrape_stocks]
    [scrape_reddit, scrape_news, scrape_stocks] >> transform_silver
    transform_silver >> transform_gold
    transform_gold   >> quality_checks
    quality_checks   >> end
