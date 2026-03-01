import os
import time
from dotenv import load_dotenv
import streamlit as st
import pandas as pd
import plotly.express as px
from sqlalchemy import create_engine

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    st.error("DATABASE_URL not found in .env file!")
    st.stop()

st.set_page_config(page_title="Real-Time Crypto Pipeline", layout="wide")
st.title("📈 Real-Time Bitcoin Data Pipeline")
st.markdown("""
    This dashboard monitors a live data stream from **Binance API**, processed via **Apache Kafka**, 
    stored in **PostgreSQL** using **SQLAlchemy**, and visualized here in real-time.
""")

engine = create_engine(DATABASE_URL)

def get_data():
    query = "SELECT symbol, price, created_at FROM bitcoin_prices ORDER BY created_at DESC LIMIT 50"
    try:
        return pd.read_sql(query, engine)
    except Exception:
        return pd.DataFrame()

df = get_data()

if not df.empty:
    last_price = df.iloc[0]['price']
    prev_price = df.iloc[1]['price'] if len(df) > 1 else last_price
    delta = last_price - prev_price
    
    col1, col2 = st.columns(2)
    col1.metric(label="BTC/USDT Live Price", value=f"${last_price:,.2f}", delta=f"{delta:,.2f}")
    col2.metric(label="Total Samples Collected", value=len(df))

    fig = px.line(df, x='created_at', y='price', 
                  title='Recent Price Fluctuations (Last 50 Records)',
                  labels={'created_at': 'Time', 'price': 'Price (USD)'},
                  template="plotly_dark")
    st.plotly_chart(fig, use_container_width=True)
    
    st.subheader("Raw Stream Data")
    st.dataframe(df, use_container_width=True)
else:
    st.warning("Waiting for data... Ensure Producer and Consumer scripts are running.")

time.sleep(3)
st.rerun()