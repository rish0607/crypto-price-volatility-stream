"""Small live view over the finalized event-time windows in PostgreSQL."""
import os
import time

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://market:market@localhost:5432/market")
st.set_page_config(page_title="Crypto Stream Monitor", page_icon="📈", layout="wide")
st.title("Crypto price & volatility stream")
st.caption("Binance aggregate trades → Apache Kafka → Spark Structured Streaming → PostgreSQL")
refresh = st.sidebar.number_input("Refresh interval (seconds)", min_value=2, max_value=60, value=5)
symbol = st.sidebar.selectbox("Market", ["BTCUSDT", "ETHUSDT", "SOLUSDT"])


def load_data():
    with psycopg.connect(DATABASE_URL) as conn:
        prices = pd.read_sql("""SELECT window_start, window_end, symbol, trade_count, avg_price,
            min_price, max_price, last_price, volatility_pct, is_spike FROM market_windows
            WHERE symbol = %s ORDER BY window_end DESC LIMIT 120""", conn, params=(symbol,))
        alerts = pd.read_sql("""SELECT window_end, symbol, volatility_pct, trade_count FROM market_windows
            WHERE is_spike = true ORDER BY window_end DESC LIMIT 20""", conn)
        bad_count = pd.read_sql("SELECT count(*) AS n FROM dead_letter_events", conn).iloc[0]["n"]
    return prices.sort_values("window_end"), alerts, int(bad_count)


try:
    data, alerts, bad_count = load_data()
    c1, c2, c3 = st.columns(3)
    c1.metric("Latest window average", f"${data.iloc[-1]['avg_price']:,.4f}" if not data.empty else "Waiting for data")
    c2.metric("Latest volatility", f"{data.iloc[-1]['volatility_pct']:.3f}%" if not data.empty else "—")
    c3.metric("Malformed events", bad_count)
    if not data.empty:
        st.subheader(f"{symbol} rolling price windows")
        st.plotly_chart(px.line(data, x="window_end", y="avg_price", title="One-minute average price (10-second slide)"), use_container_width=True)
        st.plotly_chart(px.area(data, x="window_end", y="volatility_pct", title="Window range volatility (%)"), use_container_width=True)
        st.subheader("Recent windows")
        st.dataframe(data.sort_values("window_end", ascending=False), use_container_width=True, hide_index=True)
    else:
        st.info("Waiting for the first window to close. Event-time windows appear after the watermark delay.")
    st.subheader("Recent spike windows")
    st.dataframe(alerts, use_container_width=True, hide_index=True)
except Exception as exc:
    st.error(f"Database is not ready yet: {exc}")

time.sleep(refresh)
st.rerun()
