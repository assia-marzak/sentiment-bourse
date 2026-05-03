# 📊 Analyse de l'Impact du Sentiment Social sur la Performance Boursière

## Architecture du projet

```
sentiment-bourse/
├── scrapers/               # Collecte des données
│   ├── reddit_scraper.py   # Posts Reddit (API officielle)
│   ├── news_scraper.py     # Articles RSS (BBC, Reuters, Al Jazeera)
│   └── stock_scraper.py    # Cours boursiers (Yahoo Finance)
│
├── medallion/              # Architecture Bronze → Silver → Gold
│   ├── bronze/             # (données stockées en PostgreSQL)
│   ├── silver/
│   │   └── transform_silver.py   # Nettoyage + NLP sentiment
│   └── gold/
│       └── transform_gold.py     # Agrégats analytiques
│
├── orchestration/
│   └── dags/
│       └── pipeline_sentiment_bourse.py   # DAG Airflow
│
├── quality/
│   └── data_quality.py     # Tests de qualité
│
├── dashboard/
│   ├── app.py              # Dashboard Streamlit
│   ├── Dockerfile
│   └── requirements.txt
│
├── config/
│   └── init.sql            # Schéma PostgreSQL
│
├── docker-compose.yml      # Toute l'infrastructure
├── requirements.txt
└── .env                    # Variables d'environnement (NE PAS committer)
```

---

## 🚀 Démarrage rapide

### Étape 1 — Cloner et configurer

```bash
cd sentiment-bourse
cp .env .env.local   # Édite .env avec tes clés API
```

### Étape 2 — Obtenir les clés Reddit API

1. Va sur https://www.reddit.com/prefs/apps
2. Clique "Create App" → type "script"
3. Copie `client_id` et `client_secret` dans `.env`

### Étape 3 — Lancer l'infrastructure Docker

```bash
docker-compose up -d postgres minio kafka zookeeper
```

Attends 30 secondes puis vérifie :
```bash
docker-compose ps
```

### Étape 4 — Initialiser la base de données

```bash
# La base est initialisée automatiquement via config/init.sql
# Vérifie la connexion :
docker exec -it postgres psql -U admin -d sentiment_dw -c "\dn"
```

Tu dois voir : `bronze`, `silver`, `gold`

### Étape 5 — Installer les dépendances Python

```bash
python -m venv venv
venv\Scripts\activate        # Windows
pip install -r requirements.txt
```

### Étape 6 — Tester les scrapers manuellement

```bash
# Test scraper Reddit
python scrapers/reddit_scraper.py

# Test scraper news
python scrapers/news_scraper.py

# Test scraper bourse (3 mois d'historique)
python scrapers/stock_scraper.py
```

### Étape 7 — Lancer les transformations

```bash
# Bronze → Silver (nettoyage + sentiment NLP)
python medallion/silver/transform_silver.py

# Silver → Gold (agrégats analytiques)
python medallion/gold/transform_gold.py
```

### Étape 8 — Lancer le dashboard

```bash
cd dashboard
streamlit run app.py
```

Ouvre http://localhost:8501 dans ton navigateur.

### Étape 9 — Lancer Airflow (automatisation)

```bash
docker-compose up -d airflow-init
docker-compose up -d airflow-webserver airflow-scheduler
```

Ouvre http://localhost:8080 (admin/admin) et active le DAG `sentiment_bourse_pipeline`.

---

## 🌐 Accès aux interfaces

| Service | URL | Credentials |
|---|---|---|
| Dashboard Streamlit | http://localhost:8501 | — |
| Apache Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |
| PostgreSQL | localhost:5432 | admin / admin123 |

---

## 📦 Services Docker

| Conteneur | Rôle |
|---|---|
| `postgres` | Data Warehouse + Airflow metadata |
| `minio` | Data Lake (stockage brut S3-compatible) |
| `kafka` | Streaming des événements |
| `zookeeper` | Coordinateur Kafka |
| `airflow-webserver` | Interface Airflow |
| `airflow-scheduler` | Planificateur de tâches |
| `dashboard` | Dashboard Streamlit |

---

## 🔧 Commandes utiles

```bash
# Voir les logs d'un conteneur
docker logs -f airflow-scheduler

# Vérifier les données en base
docker exec -it postgres psql -U admin -d sentiment_dw \
  -c "SELECT ticker, COUNT(*) FROM bronze.social_posts GROUP BY ticker;"

# Vérifier les résultats Gold
docker exec -it postgres psql -U admin -d sentiment_dw \
  -c "SELECT * FROM gold.daily_sentiment_vs_stock LIMIT 10;"

# Stopper tout
docker-compose down

# Stopper et supprimer les volumes (reset complet)
docker-compose down -v
```

---

## 📐 Architecture Médaillon

```
Bronze  → Données brutes : posts Reddit/News + cours boursiers
Silver  → Nettoyage HTML, normalisation, détection langue, score sentiment (FinBERT/VADER)
Gold    → Agrégats : sentiment moyen par (ticker, date) + corrélation avec rendement boursier
```

## 🤖 Modèle NLP

- **FinBERT** (recommandé) : modèle BERT spécialisé en finance, labels positive/negative/neutral
- **VADER** (fallback) : analyse de sentiment basée sur des règles, plus rapide, sans GPU
