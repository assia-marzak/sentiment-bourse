"""
scrapers/stock_scraper.py
─────────────────────────
Collecte les cours boursiers historiques et temps réel
via la librairie yfinance (Yahoo Finance).

Installation : pip install yfinance python-dotenv psycopg2-binary
"""

import os
import logging
from datetime import datetime, timedelta
from dotenv import load_dotenv
import yfinance as yf
import psycopg2
from psycopg2.extras import execute_values

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

TICKERS = os.getenv("TICKERS", "AAPL,TSLA,GOOGL,MSFT,AMZN,NVDA,META").split(",")


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", 5432),
        dbname=os.getenv("POSTGRES_DB", "sentiment_dw"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


def fetch_stock_history(ticker: str, days_back: int = 30) -> list[dict]:
    """
    Télécharge l'historique des cours pour un ticker donné.
    Par défaut : 30 derniers jours.
    """
    end_date = datetime.today()
    start_date = end_date - timedelta(days=days_back)

    log.info(f"Fetching {ticker} from {start_date.date()} to {end_date.date()}")
    df = yf.download(ticker, start=start_date, end=end_date, progress=False)

    if df.empty:
        log.warning(f"Aucune donnée pour {ticker}")
        return []

    records = []
    for date, row in df.iterrows():
        records.append({
            "ticker": ticker,
            "date": date.date(),
            "open_price": float(row["Open"]),
            "high_price": float(row["High"]),
            "low_price": float(row["Low"]),
            "close_price": float(row["Close"]),
            "volume": int(row["Volume"]),
        })

    log.info(f"{ticker} — {len(records)} jours de données récupérés")
    return records


def save_stock_prices(records: list[dict], conn) -> int:
    """Insère les cours dans bronze.stock_prices. Ignore les doublons."""
    if not records:
        return 0

    query = """
        INSERT INTO bronze.stock_prices
            (ticker, date, open_price, high_price, low_price, close_price, volume)
        VALUES %s
        ON CONFLICT (ticker, date) DO UPDATE SET
            close_price = EXCLUDED.close_price,
            volume = EXCLUDED.volume
    """
    values = [
        (r["ticker"], r["date"], r["open_price"], r["high_price"],
         r["low_price"], r["close_price"], r["volume"])
        for r in records
    ]

    with conn.cursor() as cur:
        execute_values(cur, query, values)
        count = cur.rowcount
    conn.commit()
    return count


def run_batch_fetch(days_back: int = 30):
    """Télécharge les cours de tous les tickers configurés."""
    log.info("=== Démarrage collecte cours boursiers ===")
    conn = get_db_connection()
    total = 0

    for ticker in TICKERS:
        try:
            records = fetch_stock_history(ticker, days_back=days_back)
            inserted = save_stock_prices(records, conn)
            total += inserted
            log.info(f"{ticker} — {inserted} entrées sauvegardées")
        except Exception as e:
            log.error(f"Erreur pour {ticker} : {e}")

    conn.close()
    log.info(f"=== Collecte terminée : {total} entrées au total ===")
    return total


if __name__ == "__main__":
    run_batch_fetch(days_back=90)  # 3 mois d'historique au démarrage
