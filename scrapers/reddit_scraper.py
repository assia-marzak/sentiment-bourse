"""
scrapers/reddit_scraper.py
──────────────────────────
Collecte les posts Reddit SANS clé API.
Méthode : ajouter .json à la fin de n'importe quelle URL Reddit.

Ex: https://www.reddit.com/r/wallstreetbets/hot.json

Installation : pip install requests psycopg2-binary python-dotenv
"""

import os
import re
import json
import time
import logging
import random
from datetime import datetime, timezone
from dotenv import load_dotenv
import requests
import psycopg2
from psycopg2.extras import execute_values

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Tickers à détecter dans les posts ───
TICKERS = os.getenv("TICKERS", "AAPL,TSLA,GOOGL,MSFT,AMZN,NVDA,META").split(",")
TICKER_PATTERN = re.compile(r"\b(" + "|".join(TICKERS) + r")\b", re.IGNORECASE)

SUBREDDITS = os.getenv(
    "SUBREDDITS",
    "wallstreetbets,investing,stocks,StockMarket"
).split(",")

# ─── Headers pour imiter un vrai navigateur ───
# Sans ça Reddit retourne une erreur 429 (trop de requêtes)
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
}

BASE_URL = "https://www.reddit.com/r/{subreddit}/{sort}.json"


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", 5432)),
        dbname=os.getenv("POSTGRES_DB", "sentiment_dw"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


def detect_ticker(text: str) -> str | None:
    """Retourne le premier ticker trouvé dans le texte."""
    if not text:
        return None
    match = TICKER_PATTERN.search(text.upper())
    return match.group(1) if match else None


def fetch_subreddit_page(
    subreddit: str,
    sort: str = "hot",
    limit: int = 100,
    after: str = None
) -> dict | None:
    """
    Appelle l'URL Reddit .json et retourne les données brutes.

    URL construite :
    https://www.reddit.com/r/{subreddit}/{sort}.json?limit=100&after=xxx
    """
    url = BASE_URL.format(subreddit=subreddit, sort=sort)
    params = {"limit": limit}
    if after:
        params["after"] = after  # Pour la pagination

    try:
        response = requests.get(url, headers=HEADERS, params=params, timeout=15)

        # Reddit retourne 429 si on va trop vite
        if response.status_code == 429:
            wait = int(response.headers.get("Retry-After", 60))
            log.warning(f"Rate limit atteint, pause de {wait}s...")
            time.sleep(wait)
            return None

        response.raise_for_status()
        return response.json()

    except requests.exceptions.RequestException as e:
        log.error(f"Erreur HTTP pour r/{subreddit} : {e}")
        return None


def parse_posts(data: dict, subreddit: str) -> list[dict]:
    """
    Extrait les posts depuis la réponse JSON Reddit.

    Structure JSON Reddit :
    {
      "data": {
        "children": [
          {
            "kind": "t3",
            "data": {
              "id": "abc123",
              "title": "TSLA to the moon!",
              "selftext": "...",
              "author": "trader99",
              "score": 1500,
              "created_utc": 1705312200,
              ...
            }
          }
        ],
        "after": "t3_xyz"   <- token pour la page suivante
      }
    }
    """
    posts = []

    if not data or "data" not in data:
        return posts

    children = data["data"].get("children", [])

    for child in children:
        if child.get("kind") != "t3":  # t3 = post, t1 = commentaire
            continue

        post_data = child["data"]

        title   = post_data.get("title", "")
        content = post_data.get("selftext", "")
        full_text = f"{title} {content}"

        # Détection du ticker mentionné
        ticker = detect_ticker(full_text)

        # Conversion timestamp Unix -> datetime
        created_utc = post_data.get("created_utc", 0)
        published_at = datetime.fromtimestamp(created_utc, tz=timezone.utc)

        posts.append({
            "source": "reddit",
            "platform_id": post_data.get("id", ""),
            "title": title[:500],
            "content": content[:5000] if content != "[removed]" else None,
            "author": post_data.get("author", "[deleted]"),
            "url": f"https://reddit.com{post_data.get('permalink', '')}",
            "published_at": published_at,
            "ticker": ticker,
            "raw_json": json.dumps({
                "score": post_data.get("score", 0),
                "upvote_ratio": post_data.get("upvote_ratio", 0),
                "num_comments": post_data.get("num_comments", 0),
                "subreddit": subreddit,
                "flair": post_data.get("link_flair_text"),
                "is_self": post_data.get("is_self", True),
            }),
        })

    return posts


def scrape_subreddit(
    subreddit: str,
    sort: str = "hot",
    limit: int = 100,
    pages: int = 1
) -> list[dict]:
    """
    Scrape un subreddit complet avec pagination optionnelle.

    - sort  : "hot", "new", "top", "rising"
    - limit : posts par page (max 100)
    - pages : nombre de pages a recuperer (1 page = 100 posts max)
    """
    all_posts = []
    after = None  # Token de pagination

    for page_num in range(pages):
        log.info(f"r/{subreddit} [{sort}] — page {page_num + 1}/{pages}")

        data = fetch_subreddit_page(subreddit, sort=sort, limit=limit, after=after)
        if not data:
            break

        posts = parse_posts(data, subreddit)
        if not posts:
            log.info(f"r/{subreddit} — plus de posts disponibles")
            break

        all_posts.extend(posts)

        # Recupere le token "after" pour la page suivante
        after = data["data"].get("after")
        if not after:
            break  # Plus de pages disponibles

        # Pause entre les pages pour eviter le rate limiting
        sleep_time = random.uniform(2, 4)
        time.sleep(sleep_time)

    ticker_count = sum(1 for p in all_posts if p["ticker"])
    log.info(
        f"r/{subreddit} — {len(all_posts)} posts scrapes, "
        f"{ticker_count} avec ticker detecte"
    )
    return all_posts


def save_to_postgres(posts: list[dict], conn) -> int:
    """
    Insere les posts dans bronze.social_posts.
    ON CONFLICT DO NOTHING evite les doublons sur platform_id.
    """
    if not posts:
        return 0

    query = """
        INSERT INTO bronze.social_posts
            (source, platform_id, title, content, author,
             url, published_at, ticker, raw_json)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    values = [
        (
            p["source"], p["platform_id"], p["title"], p["content"],
            p["author"], p["url"], p["published_at"],
            p["ticker"], p["raw_json"],
        )
        for p in posts
    ]

    with conn.cursor() as cur:
        execute_values(cur, query, values)
        inserted = cur.rowcount
    conn.commit()
    return inserted


def run_batch_scrape(sort: str = "hot", limit: int = 100, pages: int = 1) -> int:
    """Point d'entree principal — scrape tous les subreddits configures."""
    log.info("=" * 50)
    log.info("Demarrage scraping Reddit (methode .json, sans cle API)")
    log.info(f"Subreddits : {SUBREDDITS}")
    log.info("=" * 50)

    conn = get_db_connection()
    total_inserted = 0

    for subreddit in SUBREDDITS:
        try:
            posts = scrape_subreddit(subreddit, sort=sort, limit=limit, pages=pages)
            inserted = save_to_postgres(posts, conn)
            total_inserted += inserted
            log.info(f"r/{subreddit} -> {inserted} nouveaux posts inseres en base")
            time.sleep(random.uniform(3, 6))
        except Exception as e:
            log.error(f"Erreur sur r/{subreddit} : {e}")
            continue

    conn.close()
    log.info(f"Scraping termine : {total_inserted} posts inseres au total")
    return total_inserted


def test_sans_bdd():
    """
    Test rapide SANS base de données pour verifier que le scraping marche.
    Commande : python scrapers/reddit_scraper.py test
    """
    log.info("=== MODE TEST (sans BDD) ===")
    data = fetch_subreddit_page("wallstreetbets", sort="hot", limit=5)

    if not data:
        log.error("Echec de la connexion a Reddit")
        return

    posts = parse_posts(data, "wallstreetbets")
    log.info(f"{len(posts)} posts recuperes :")
    for p in posts:
        ticker_str = f"[{p['ticker']}]" if p["ticker"] else "[pas de ticker]"
        print(f"  {ticker_str} {p['title'][:70]}")


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "test":
        test_sans_bdd()
    else:
        run_batch_scrape(sort="hot", limit=100, pages=2)
