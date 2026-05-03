"""
dashboard/app.py
────────────────
Dashboard Streamlit : Analyse de l'impact du sentiment social
sur la performance boursière.

Lancement : streamlit run app.py
"""

import os
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import psycopg2
from datetime import date, timedelta

# ─── Configuration de la page ───
st.set_page_config(
    page_title="Sentiment → Bourse",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─── Connexion base de données ───
@st.cache_resource
def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", 5432),
        dbname=os.getenv("POSTGRES_DB", "sentiment_dw"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )


@st.cache_data(ttl=300)  # Cache 5 minutes
def load_daily_data(ticker: str, days: int) -> pd.DataFrame:
    """Charge les données Gold pour un ticker sur N jours."""
    conn = get_connection()
    query = """
        SELECT
            date, ticker,
            post_count, avg_sentiment_score,
            positive_count, negative_count, neutral_count,
            close_price, daily_return
        FROM gold.daily_sentiment_vs_stock
        WHERE ticker = %s
          AND date >= CURRENT_DATE - INTERVAL '%s days'
        ORDER BY date
    """
    df = pd.read_sql(query, conn, params=(ticker, days))
    df["date"] = pd.to_datetime(df["date"])
    return df


@st.cache_data(ttl=300)
def load_top_tickers() -> pd.DataFrame:
    conn = get_connection()
    query = """
        SELECT ticker, mention_count, avg_sentiment
        FROM gold.top_mentioned_tickers
        WHERE date = CURRENT_DATE
        ORDER BY mention_count DESC
        LIMIT 10
    """
    return pd.read_sql(query, conn)


@st.cache_data(ttl=300)
def load_source_breakdown(ticker: str) -> pd.DataFrame:
    conn = get_connection()
    query = """
        SELECT source, date, post_count, avg_sentiment
        FROM gold.source_performance
        WHERE ticker = %s
          AND date >= CURRENT_DATE - INTERVAL '30 days'
        ORDER BY date
    """
    return pd.read_sql(query, conn, params=(ticker,))


# ══════════════════════════════════════
#  SIDEBAR — Filtres
# ══════════════════════════════════════
with st.sidebar:
    st.title("⚙️ Paramètres")
    selected_ticker = st.selectbox(
        "Ticker boursier",
        ["AAPL", "TSLA", "GOOGL", "MSFT", "AMZN", "NVDA", "META"],
        index=1,
    )
    days_range = st.slider("Période (jours)", min_value=7, max_value=90, value=30)
    st.divider()
    st.markdown("**Sources actives**")
    show_reddit = st.checkbox("Reddit", value=True)
    show_news   = st.checkbox("News", value=True)
    st.divider()
    if st.button("🔄 Rafraîchir les données"):
        st.cache_data.clear()
        st.rerun()


# ══════════════════════════════════════
#  HEADER
# ══════════════════════════════════════
st.title("📊 Sentiment Social → Performance Boursière")
st.caption(f"Analyse de l'impact du sentiment des réseaux sociaux sur **{selected_ticker}**")

# ─── Chargement des données ───
try:
    df = load_daily_data(selected_ticker, days_range)
    top_tickers = load_top_tickers()
    source_df = load_source_breakdown(selected_ticker)
except Exception as e:
    st.error(f"Erreur de connexion à la base de données : {e}")
    st.info("Assurez-vous que Docker est lancé et que le pipeline a été exécuté.")
    st.stop()

if df.empty:
    st.warning("Aucune donnée disponible. Lancez d'abord le pipeline de scraping.")
    st.stop()

# ══════════════════════════════════════
#  KPIs — Métriques clés
# ══════════════════════════════════════
col1, col2, col3, col4 = st.columns(4)

latest = df.iloc[-1]
avg_sentiment = df["avg_sentiment_score"].mean()
total_posts   = df["post_count"].sum()
last_return   = df["daily_return"].iloc[-1] if "daily_return" in df.columns else 0

with col1:
    st.metric("Score sentiment moyen", f"{avg_sentiment:.3f}",
              delta=f"{avg_sentiment - df['avg_sentiment_score'].mean():.3f}")
with col2:
    st.metric("Posts analysés", f"{total_posts:,}")
with col3:
    price = latest.get("close_price", 0)
    st.metric("Cours actuel", f"${price:.2f}" if price else "N/A")
with col4:
    ret = last_return * 100 if last_return else 0
    st.metric("Rendement J-1", f"{ret:.2f}%", delta=f"{ret:.2f}%")

st.divider()

# ══════════════════════════════════════
#  GRAPHIQUE PRINCIPAL — Sentiment vs Cours
# ══════════════════════════════════════
st.subheader(f"📈 Évolution sentiment vs cours — {selected_ticker}")

fig = make_subplots(
    rows=2, cols=1,
    shared_xaxes=True,
    vertical_spacing=0.08,
    subplot_titles=("Score de sentiment moyen", f"Cours de clôture ({selected_ticker})"),
    row_heights=[0.4, 0.6],
)

# Sentiment (barres colorées)
colors = df["avg_sentiment_score"].apply(
    lambda s: "#22c55e" if s > 0.05 else ("#ef4444" if s < -0.05 else "#94a3b8")
)
fig.add_trace(
    go.Bar(
        x=df["date"], y=df["avg_sentiment_score"],
        name="Sentiment", marker_color=colors,
        showlegend=False,
    ),
    row=1, col=1,
)
fig.add_hline(y=0, line_dash="dash", line_color="gray", row=1, col=1)

# Cours boursier
fig.add_trace(
    go.Scatter(
        x=df["date"], y=df["close_price"],
        name=selected_ticker, line=dict(color="#6366f1", width=2),
        fill="tozeroy", fillcolor="rgba(99,102,241,0.1)",
    ),
    row=2, col=1,
)

fig.update_layout(height=500, hovermode="x unified", template="plotly_white")
st.plotly_chart(fig, use_container_width=True)

# ══════════════════════════════════════
#  RÉPARTITION DU SENTIMENT
# ══════════════════════════════════════
col_left, col_right = st.columns(2)

with col_left:
    st.subheader("🎯 Répartition du sentiment")
    total_pos = df["positive_count"].sum()
    total_neg = df["negative_count"].sum()
    total_neu = df["neutral_count"].sum()

    pie_fig = px.pie(
        values=[total_pos, total_neg, total_neu],
        names=["Positif", "Négatif", "Neutre"],
        color_discrete_map={"Positif": "#22c55e", "Négatif": "#ef4444", "Neutre": "#94a3b8"},
        hole=0.4,
    )
    pie_fig.update_layout(height=320)
    st.plotly_chart(pie_fig, use_container_width=True)

with col_right:
    st.subheader("🔥 Top tickers mentionnés")
    if not top_tickers.empty:
        bar_fig = px.bar(
            top_tickers, x="mention_count", y="ticker",
            orientation="h",
            color="avg_sentiment",
            color_continuous_scale=["#ef4444", "#94a3b8", "#22c55e"],
            color_continuous_midpoint=0,
            labels={"mention_count": "Mentions", "ticker": "Ticker", "avg_sentiment": "Sentiment"},
        )
        bar_fig.update_layout(height=320, yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(bar_fig, use_container_width=True)
    else:
        st.info("Données non disponibles")

# ══════════════════════════════════════
#  VOLUME DE POSTS PAR SOURCE
# ══════════════════════════════════════
st.subheader("📰 Volume de posts par source")
if not source_df.empty:
    src_fig = px.area(
        source_df, x="date", y="post_count", color="source",
        labels={"post_count": "Nombre de posts", "date": "Date"},
    )
    src_fig.update_layout(height=300, template="plotly_white")
    st.plotly_chart(src_fig, use_container_width=True)

# ══════════════════════════════════════
#  TABLE — Données brutes Gold
# ══════════════════════════════════════
with st.expander("🗃️ Voir les données brutes (Gold)"):
    display_df = df[["date", "post_count", "avg_sentiment_score",
                      "close_price", "daily_return"]].copy()
    display_df.columns = ["Date", "Posts", "Sentiment moyen", "Cours clôture", "Rendement"]
    display_df["Rendement"] = display_df["Rendement"].apply(
        lambda x: f"{x*100:.2f}%" if pd.notna(x) else "N/A"
    )
    st.dataframe(display_df, use_container_width=True, hide_index=True)
