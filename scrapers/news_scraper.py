"""
scrapers/news_scraper.py
────────────────────────
Collecte les articles de presse financière depuis :
  - Reuters
  - BBC Business
  - Al Jazeera Business
  - Hespress (Maroc)

Installation : pip install requests beautifulsoup4 python-dotenv psycopg2-binary
"""

import os
import re
import json
import logging
import hashlib
from datetime import datetime
from dotenv import load_dotenv
import requests
from bs4 import BeautifulSoup
import psycopg2
from psycopg2.extras import execute_values

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

TICKERS = os.getenv("TICKERS", "AAPL,TSLA,GOOGL,MSFT,AMZN,NVDA,META").split(",")
TICKER_PATTERN = re.compile(r"\b(" + "|".join(TICKERS) + r")\b", re.IGNORECASE)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    )
}

# ─── Configuration des sources ───
SOURCES = {
    "bbc_business": {
        "url": "https://feeds.bbci.co.uk/news/business/rss.xml",
        "type": "rss",
    },
    "reuters_markets": {
        "url": "https://feeds.reuters.com/reuters/businessNews",
        "type": "rss",
    },
    "aljazeera_economy": {
        "url": "https://www.aljazeera.com/xml/rss/all.xml",
        "type": "rss",
    },
}


def parse_rss_feed(source_name: str, config: dict) -> list[dict]:
    """Parse un flux RSS et retourne une liste d'articles."""
    articles = []
    try:
        resp = requests.get(config["url"], headers=HEADERS, timeout=15)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.content, "xml")

        for item in soup.find_all("item")[:50]:  # max 50 articles par source
            title = item.find("title")
            desc  = item.find("description")
            link  = item.find("link")
            pub   = item.find("pubDate")

            title_text = title.get_text(strip=True) if title else ""
            desc_text  = desc.get_text(strip=True) if desc else ""
            full_text  = f"{title_text} {desc_text}"

            # Détecte le ticker mentionné
            match = TICKER_PATTERN.search(full_text.upper())
            ticker = match.group(1) if match else None

            # ID unique basé sur l'URL
            url_str = link.get_text(strip=True) if link else ""
            platform_id = hashlib.md5(url_str.encode()).hexdigest()[:20]

            # Parse la date
            published_at = None
            if pub:
                try:
                    from email.utils import parsedate_to_datetime
                    published_at = parsedate_to_datetime(pub.get_text(strip=True))
                except Exception:
                    published_at = datetime.utcnow()

            articles.append({
                "source": source_name,
                "platform_id": platform_id,
                "title": title_text[:500],
                "content": desc_text[:5000],
                "author": source_name,
                "url": url_str,
                "published_at": published_at or datetime.utcnow(),
                "ticker": ticker,
                "raw_json": json.dumps({"source": source_name}),
            })

    except Exception as e:
        log.error(f"Erreur scraping {source_name} : {e}")

    log.info(f"{source_name} — {len(articles)} articles, "
             f"{sum(1 for a in articles if a['ticker'])} avec ticker")
    return articles


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", 5432),
        dbname=os.getenv("POSTGRES_DB", "sentiment_dw"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


def save_articles(articles: list[dict], conn) -> int:
    if not articles:
        return 0

    query = """
        INSERT INTO bronze.social_posts
            (source, platform_id, title, content, author, url, published_at, ticker, raw_json)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    values = [
        (a["source"], a["platform_id"], a["title"], a["content"],
         a["author"], a["url"], a["published_at"], a["ticker"], a["raw_json"])
        for a in articles
    ]
    with conn.cursor() as cur:
        execute_values(cur, query, values)
        count = cur.rowcount
    conn.commit()
    return count


def run_news_scrape():
    """Scrape toutes les sources d'actualité configurées."""
    log.info("=== Démarrage scraping actualités financières ===")
    conn = get_db_connection()
    total = 0

    for source_name, config in SOURCES.items():
        articles = parse_rss_feed(source_name, config)
        inserted = save_articles(articles, conn)
        total += inserted
        log.info(f"{source_name} — {inserted} articles insérés")

    conn.close()
    log.info(f"=== Scraping news terminé : {total} articles ===")
    return total


if __name__ == "__main__":
    run_news_scrape()
