Live Link - https://weather-data-pipeline-zjqzz7tl7suedzxfepwsdb.streamlit.app/

# Automated Weather Data Pipeline

Daily ETL pipeline: **Open-Meteo API -> Python -> PostgreSQL (raw -> analytics) -> Power BI**, orchestrated by **Apache Airflow** in Docker.

## Architecture
API -> extract (Python) -> `raw.weather_daily` -> SQL transforms -> `analytics.*` -> dashboard
Scheduled daily at 6:00 AM with retries, idempotent upserts and data quality checks.

## Run it
1. Install Docker Desktop.
2. `docker compose up airflow-init`
3. `docker compose up -d`
4. Open http://localhost:8080 (login: admin / admin)
5. Turn on the `weather_pipeline` DAG and trigger it.

## Query the data
Connect any SQL client or Power BI to `localhost:5433`, db `weather`, user `airflow`, password `airflow`.

```sql
SELECT * FROM analytics.monthly_summary ORDER BY month DESC, city;
```

## Roadmap
- [ ] dbt models + tests
- [ ] Power BI dashboard screenshots
- [ ] Failure alerts (email/Telegram)
- [ ] Historical backfill

## Dashboard (Streamlit)
```
pip install -r requirements.txt
set DATABASE_URL=postgresql://...      # optional; without it the app shows demo data
streamlit run streamlit_app/app.py
```
Deployed on Streamlit Community Cloud; the database URL is stored in Streamlit Secrets (never in Git).

## Hosted database (Neon)
Copy `.env.example` to `.env`, set `WEATHER_DB_URL` to your Neon connection string, then run `docker compose down` and `docker compose up -d`.
