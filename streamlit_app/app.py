"""Streamlit dashboard for the automated weather pipeline.

Reads analytics.daily_weather from Postgres (DATABASE_URL in Streamlit secrets
or an environment variable). Falls back to a bundled demo CSV if no database
is configured, so the app always loads.
"""
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="India Weather Pipeline", page_icon="🌦️", layout="wide")

SAMPLE_CSV = Path(__file__).parent / "data" / "sample_daily_weather.csv"
QUERY = """
    SELECT city, weather_date, temp_max_c, temp_min_c, temp_avg_c,
           precipitation_mm, wind_max_kmh, is_rainy, temp_max_7d_avg
    FROM analytics.daily_weather
    ORDER BY weather_date
"""
NUM_COLS = ["temp_max_c", "temp_min_c", "temp_avg_c", "precipitation_mm",
            "wind_max_kmh", "temp_max_7d_avg"]


def get_db_url():
    try:
        if "DATABASE_URL" in st.secrets:
            return st.secrets["DATABASE_URL"]
    except Exception:
        pass
    return os.getenv("DATABASE_URL")


@st.cache_data(ttl=3600, show_spinner="Loading data...")
def load_data():
    """Returns (dataframe, source) where source is 'live' or 'demo'."""
    url = get_db_url()
    df, source = None, "demo"
    if url:
        try:
            from sqlalchemy import create_engine
            df = pd.read_sql(QUERY, create_engine(url))
            source = "live"
        except Exception as exc:
            st.warning(f"Could not read the database, showing demo data. ({type(exc).__name__})")
            df = None
        if df is not None and df.empty:
            df, source = None, "demo"
    if df is None:
        df = pd.read_csv(SAMPLE_CSV)
    df["weather_date"] = pd.to_datetime(df["weather_date"])
    for col in NUM_COLS:
        df[col] = pd.to_numeric(df[col])
    df["is_rainy"] = df["is_rainy"].astype(bool)
    return df, source


df, source = load_data()

st.title("🌦️ India Weather Pipeline Dashboard")
if source == "live":
    st.caption("Live data from PostgreSQL, loaded daily by an Apache Airflow pipeline (Open-Meteo API).")
else:
    st.info("Showing demo data. Connect the database (DATABASE_URL) to see live pipeline data.")

# ---- Filters
st.sidebar.header("Filters")
all_cities = sorted(df["city"].unique())
cities = st.sidebar.multiselect("Cities", all_cities, default=all_cities)
min_d, max_d = df["weather_date"].min().date(), df["weather_date"].max().date()
date_range = st.sidebar.date_input("Date range", (min_d, max_d), min_value=min_d, max_value=max_d)
if isinstance(date_range, tuple) and len(date_range) == 2:
    start, end = date_range
else:
    start, end = min_d, max_d

view = df[(df["city"].isin(cities)) &
          (df["weather_date"].dt.date >= start) &
          (df["weather_date"].dt.date <= end)]

if view.empty:
    st.warning("No data for the selected filters.")
    st.stop()

# ---- KPIs
hottest = view.loc[view["temp_max_c"].idxmax()]
k1, k2, k3, k4 = st.columns(4)
k1.metric("Average temperature", f"{view['temp_avg_c'].mean():.1f} °C")
k2.metric("Hottest day", f"{hottest['temp_max_c']:.1f} °C",
          f"{hottest['city']}, {hottest['weather_date']:%d %b}", delta_color="off")
k3.metric("Total rainfall", f"{view['precipitation_mm'].sum():.0f} mm")
k4.metric("Rainy days", int(view["is_rainy"].sum()))

# ---- Charts
st.subheader("Temperature trend")
fig = px.line(view, x="weather_date", y="temp_max_7d_avg", color="city",
              labels={"weather_date": "Date", "temp_max_7d_avg": "Max temp, 7-day avg (°C)"})
st.plotly_chart(fig, width="stretch")

c1, c2 = st.columns(2)
with c1:
    st.subheader("Average temperature by city")
    by_city = view.groupby("city", as_index=False)["temp_avg_c"].mean().round(1)
    st.plotly_chart(px.bar(by_city, x="city", y="temp_avg_c", color="city",
                           labels={"temp_avg_c": "Avg temp (°C)", "city": ""}),
                    width="stretch")
with c2:
    st.subheader("Monthly rainfall")
    monthly = (view.assign(month=view["weather_date"].dt.to_period("M").dt.to_timestamp())
                   .groupby(["month", "city"], as_index=False)["precipitation_mm"].sum())
    st.plotly_chart(px.bar(monthly, x="month", y="precipitation_mm", color="city", barmode="group",
                           labels={"precipitation_mm": "Rainfall (mm)", "month": ""}),
                    width="stretch")

with st.expander("View data"):
    st.dataframe(view.sort_values("weather_date", ascending=False), width="stretch")

st.caption("Pipeline: Open-Meteo API → Python → PostgreSQL (raw → analytics) → Airflow (daily) → Streamlit")
