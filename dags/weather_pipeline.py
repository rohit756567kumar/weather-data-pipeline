"""Daily weather ETL: Open-Meteo API -> Postgres raw -> analytics -> quality checks."""
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "weather_db"
SQL_DIR = Path("/opt/airflow/sql")

CITIES = {
    "Karnal":    (29.69, 76.99),
    "Delhi":     (28.61, 77.21),
    "Mumbai":    (19.08, 72.88),
    "Bengaluru": (12.97, 77.59),
    "Chennai":   (13.08, 80.27),
    "Kolkata":   (22.57, 88.36),
}

API_URL = "https://api.open-meteo.com/v1/forecast"


def run_sql_file(filename: str):
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    hook.run((SQL_DIR / filename).read_text())


def extract_and_load_raw():
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    upsert = """
        INSERT INTO raw.weather_daily
            (city, weather_date, temp_max_c, temp_min_c, precipitation_mm, wind_max_kmh)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (city, weather_date) DO UPDATE SET
            temp_max_c = EXCLUDED.temp_max_c,
            temp_min_c = EXCLUDED.temp_min_c,
            precipitation_mm = EXCLUDED.precipitation_mm,
            wind_max_kmh = EXCLUDED.wind_max_kmh,
            ingested_at = NOW();
    """
    total = 0
    for city, (lat, lon) in CITIES.items():
        resp = requests.get(
            API_URL,
            params={
                "latitude": lat,
                "longitude": lon,
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max",
                "past_days": 7,
                "forecast_days": 1,
                "timezone": "Asia/Kolkata",
            },
            timeout=30,
        )
        resp.raise_for_status()
        d = resp.json()["daily"]
        rows = list(zip(
            [city] * len(d["time"]),
            d["time"],
            d["temperature_2m_max"],
            d["temperature_2m_min"],
            d["precipitation_sum"],
            d["wind_speed_10m_max"],
        ))
        for row in rows:  # upsert => safe to re-run (idempotent)
            hook.run(upsert, parameters=row)
        total += len(rows)
        print(f"{city}: loaded {len(rows)} rows")
    print(f"Total rows upserted: {total}")


def data_quality_checks():
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    checks = {
        "table is empty":
            "SELECT COUNT(*) = 0 FROM analytics.daily_weather",
        "null temperatures":
            "SELECT COUNT(*) > 0 FROM analytics.daily_weather WHERE temp_max_c IS NULL OR temp_min_c IS NULL",
        "temperature out of range (-50 to 60 C)":
            "SELECT COUNT(*) > 0 FROM analytics.daily_weather WHERE temp_max_c NOT BETWEEN -50 AND 60",
        "min temp above max temp":
            "SELECT COUNT(*) > 0 FROM analytics.daily_weather WHERE temp_min_c > temp_max_c",
        "negative rainfall":
            "SELECT COUNT(*) > 0 FROM analytics.daily_weather WHERE precipitation_mm < 0",
    }
    failed = [name for name, q in checks.items() if hook.get_first(q)[0]]
    if failed:
        raise ValueError(f"Data quality checks failed: {failed}")
    print("All data quality checks passed")


default_args = {
    "owner": "you",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="weather_pipeline",
    description="Daily weather ETL for Indian cities",
    start_date=datetime(2025, 1, 1),
    schedule="0 6 * * *",   # every day at 6:00 AM
    catchup=False,
    default_args=default_args,
    tags=["portfolio", "etl"],
) as dag:

    create_tables = PythonOperator(
        task_id="create_tables",
        python_callable=run_sql_file,
        op_args=["01_create_tables.sql"],
    )
    extract_load = PythonOperator(
        task_id="extract_and_load_raw",
        python_callable=extract_and_load_raw,
    )
    transform = PythonOperator(
        task_id="transform_analytics",
        python_callable=run_sql_file,
        op_args=["02_transform.sql"],
    )
    quality = PythonOperator(
        task_id="data_quality_checks",
        python_callable=data_quality_checks,
    )

    create_tables >> extract_load >> transform >> quality
