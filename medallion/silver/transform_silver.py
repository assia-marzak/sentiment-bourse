"""
medallion/silver/transform_silver.py
──────────────────────────────────────
Transformation Bronze → Silver :
  1. Nettoyage HTML et normalisation du texte
  2. Détection de la langue
  3. Analyse de sentiment avec FinBERT (modèle spécialisé finance)
     Fallback : VADER si GPU non disponible

Installation :
  pip install transformers torch langdetect vaderSentiment
  pip install beautifulsoup4 psycopg2-binary python-dotenv
"""

import os
import re
import logging
from datetime import datetime
from dotenv import load_dotenv
from bs4 import BeautifulSoup
import psycopg2
from psycopg2.extras import execute_values

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Chargement du modèle de sentiment ───
def load_sentiment_model():
    """
    Tente de charger FinBERT (modèle de sentiment financier).
    Si impossible, utilise VADER (plus léger).
    """
    try:
        from transformers import pipeline
        log.info("Chargement de FinBERT...")
        model = pipeline(
            "text-classification",
            model="ProsusAI/finbert",
            truncation=True,
            max_length=512,
        )
        log.info("FinBERT chargé avec succès")
        return "finbert", model
    except Exception as e:
        log.warning(f"FinBERT non disponible ({e}), fallback sur VADER")
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
        return "vader", SentimentIntensityAnalyzer()


# ─── Nettoyage du texte ───
def clean_text(text: str) -> str:
    """Supprime HTML, normalise espaces, supprime caractères spéciaux."""
    if not text:
        return ""
    # Suppression HTML
    soup = BeautifulSoup(text, "html.parser")
    text = soup.get_text(separator=" ")
    # Suppression URLs
    text = re.sub(r"http\S+|www\S+", "", text)
    # Suppression emojis et caractères non-standard
    text = re.sub(r"[^\w\s.,!?;:'\"-]", " ", text)
    # Normalisation espaces
    text = re.sub(r"\s+", " ", text).strip()
    return text[:2000]  # Limite pour le modèle


def detect_language(text: str) -> str:
    """Détecte la langue du texte (en, fr, ar, etc.)."""
    try:
        from langdetect import detect
        return detect(text)
    except Exception:
        return "unknown"


def get_sentiment_finbert(text: str, model) -> tuple[str, float]:
    """
    Retourne (label, score) avec FinBERT.
    Labels : 'positive', 'negative', 'neutral'
    Score : entre -1 et +1
    """
    if not text or len(text) < 10:
        return "neutral", 0.0
    result = model(text[:512])[0]
    label = result["label"].lower()
    confidence = result["score"]
    # Convertit en score signé
    if label == "positive":
        score = confidence
    elif label == "negative":
        score = -confidence
    else:
        score = 0.0
    return label, round(score, 4)


def get_sentiment_vader(text: str, analyzer) -> tuple[str, float]:
    """
    Retourne (label, score) avec VADER.
    Score compound : entre -1 et +1
    """
    if not text or len(text) < 10:
        return "neutral", 0.0
    scores = analyzer.polarity_scores(text)
    compound = scores["compound"]
    if compound >= 0.05:
        label = "positive"
    elif compound <= -0.05:
        label = "negative"
    else:
        label = "neutral"
    return label, round(compound, 4)


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", 5432),
        dbname=os.getenv("POSTGRES_DB", "sentiment_dw"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


def process_bronze_batch(batch_size: int = 200):
    """
    Lit les posts bronze non encore traités,
    applique nettoyage + sentiment,
    insère dans silver.social_posts_clean.
    """
    conn = get_db_connection()
    model_name, model = load_sentiment_model()
    log.info(f"Modèle de sentiment : {model_name}")

    # Récupère les posts bronze non encore dans silver
    fetch_query = """
        SELECT b.id, b.source, b.title, b.content, b.author, b.url, b.published_at, b.ticker
        FROM bronze.social_posts b
        LEFT JOIN silver.social_posts_clean s ON s.bronze_id = b.id
        WHERE s.id IS NULL
        LIMIT %s
    """
    with conn.cursor() as cur:
        cur.execute(fetch_query, (batch_size,))
        rows = cur.fetchall()

    log.info(f"{len(rows)} posts à traiter")
    if not rows:
        conn.close()
        return 0

    records = []
    for row in rows:
        bronze_id, source, title, content, author, url, published_at, ticker = row
        # Nettoyage
        text = clean_text(f"{title or ''} {content or ''}")
        # Langue
        language = detect_language(text) if text else "unknown"
        # Sentiment
        if model_name == "finbert":
            label, score = get_sentiment_finbert(text, model)
        else:
            label, score = get_sentiment_vader(text, model)

        records.append((
            bronze_id, source,
            (title or "")[:500],
            text,
            author, url, published_at, ticker,
            language, label, score,
        ))

    insert_query = """
        INSERT INTO silver.social_posts_clean
            (bronze_id, source, title, content_clean, author, url,
             published_at, ticker, language, sentiment_label, sentiment_score)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    with conn.cursor() as cur:
        execute_values(cur, insert_query, records)
        inserted = cur.rowcount
    conn.commit()
    conn.close()

    log.info(f"Silver — {inserted} posts traités et insérés")
    return inserted


def process_stock_prices():
    """
    Calcule les rendements journaliers (daily_return)
    et insère dans silver.stock_prices_clean.
    """
    conn = get_db_connection()

    query = """
        INSERT INTO silver.stock_prices_clean (bronze_id, ticker, date, close_price, daily_return)
        SELECT
            b.id,
            b.ticker,
            b.date,
            b.close_price,
            ROUND(
                (b.close_price - LAG(b.close_price) OVER (
                    PARTITION BY b.ticker ORDER BY b.date
                )) / NULLIF(LAG(b.close_price) OVER (
                    PARTITION BY b.ticker ORDER BY b.date
                ), 0),
            6) AS daily_return
        FROM bronze.stock_prices b
        LEFT JOIN silver.stock_prices_clean s ON s.bronze_id = b.id
        WHERE s.id IS NULL
        ON CONFLICT DO NOTHING
    """
    with conn.cursor() as cur:
        cur.execute(query)
        count = cur.rowcount
    conn.commit()
    conn.close()
    log.info(f"Silver stocks — {count} entrées insérées")
    return count


if __name__ == "__main__":
    log.info("=== Transformation Silver ===")
    process_bronze_batch(batch_size=500)
    process_stock_prices()
