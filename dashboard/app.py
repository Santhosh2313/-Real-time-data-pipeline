import streamlit as st
import pandas as pd
import psycopg2
import time
import plotly.express as px

st.set_page_config(page_title="Live Stock Dashboard", layout="wide")
st.title("Real-Time Stock Moving Averages")

# Function to get data from Postgres
@st.cache_resource
def init_connection():
    return psycopg2.connect(
        host="postgres",
        database="stockdb",
        user="postgres",
        password="postgres"
    )

def get_data(conn):
    try:
        df = pd.read_sql("SELECT * FROM stock_ma ORDER BY window_end DESC LIMIT 100", conn)
        return df
    except Exception as e:
        return pd.DataFrame()

conn = init_connection()

placeholder = st.empty()

while True:
    df = get_data(conn)
    with placeholder.container():
        if not df.empty:
            df = df.sort_values(by="window_end")
            fig = px.line(df, x="window_end", y="moving_avg", color="ticker", title="Stock Moving Average")
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(df)
        else:
            st.warning("Waiting for data...")
            
    time.sleep(3)
