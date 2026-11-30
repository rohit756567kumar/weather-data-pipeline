# 🌦️ Automated Weather Data Pipeline

An end-to-end data pipeline that pulls daily weather data for 6 Indian cities, cleans and models it in PostgreSQL, validates it with automated quality checks, and serves it in a live dashboard. The workflow is orchestrated by Apache Airflow.

**🔗 Live dashboard:** https://weather-data-pipeline-zjqzz7tl7suedzxfepwsdb.streamlit.app/

![Dashboard](images/dashboard.png)

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo API] --> B[Python extract]
    B --> C[(Neon PostgreSQL<br/>raw.weather_daily)]
    C --> D[SQL transforms]
    D --> E[(analytics.daily_weather<br/>analytics.monthly_summary)]
    E --> F[Data quality checks]
    E --> G[Streamlit dashboard]
    H{{Apache Airflow<br/>daily at 6:00 AM}} -.orchestrates.-> B
    H -.-> D
    H -.-> F
```

## Airflow DAG

![Airflow DAG](images/dag.png)

`create_tables >> extract_and_load_raw >> transform_analytics >> data_quality_checks`

## Tech stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.9 (Docker, LocalExecutor) |
| Extract and load | Python (requests, Airflow PostgresHook) |
| Storage | PostgreSQL (Neon, free tier) |
| Transform | SQL (window functions, aggregates) |
| Dashboard | Streamlit + Plotly |
| Infrastructure | Docker Compose, GitHub, Streamlit Community Cloud |

## What the pipeline does

1. **Extract:** calls the Open-Meteo API for 6 cities (Karnal, Delhi, Mumbai, Bengaluru, Chennai, Kolkata): daily max/min temperature, rainfall, and wind speed.
2. **Load (raw layer):** upserts into `raw.weather_daily`, keyed on `(city, weather_date)`. Re-running the DAG never creates duplicates (idempotent).
3. **Transform (analytics layer):** builds `analytics.daily_weather` (average temperature, rainy-day flag, 7-day rolling average) and `analytics.monthly_summary`.
4. **Validate:** the quality-check task fails the run if the table is empty, temperatures are null or out of range (-50 to 60 °C), min temperature is above max, or rainfall is negative.
5. **Serve:** the Streamlit app reads the analytics table and shows KPIs, trends, city comparisons, and monthly rainfall.

## Reliability features

- Scheduled daily at 6:00 AM, with 2 retries and a 5-minute delay
- Idempotent loads via `INSERT ... ON CONFLICT DO UPDATE`
- Separate `raw` and `analytics` schemas, so raw data is never modified
- Data quality gate at the end of every run
- Secrets kept out of Git (`.env` and Streamlit Secrets)

## Run it yourself

**Prerequisites:** Docker Desktop, Git, Python 3.10+

```bash
git clone https://github.com/rohit756567/weather-data-pipeline.git
cd weather-data-pipeline

# Pipeline (local Postgres by default)
docker compose up airflow-init
docker compose up -d
# Open http://localhost:8080  (admin / admin), turn on and trigger `weather_pipeline`

# Dashboard
pip install -r requirements.txt
python -m streamlit run streamlit_app/app.py
```

**Using a hosted database (Neon):** copy `.env.example` to `.env`, set `WEATHER_DB_URL`, then run `docker compose down` and `docker compose up -d`. To point the dashboard at it, set `DATABASE_URL` as an environment variable or in Streamlit Secrets. Without it, the dashboard shows demo data.

## Project structure

```
├── dags/weather_pipeline.py      # Airflow DAG (extract, load, transform, checks)
├── sql/                          # table creation and transform scripts
├── streamlit_app/app.py          # dashboard
├── docker-compose.yml            # Airflow + Postgres
├── .env.example                  # template for the database URL
└── requirements.txt              # dashboard dependencies
```

## Challenges and what I learned

- **Idempotency:** designing the load as an upsert so retries and re-runs are safe.
- **Debugging environments:** the dashboard fell back to demo data because the Postgres driver was missing in the Python environment running Streamlit. I fixed it by installing the dependencies for the right interpreter.
- **Separating concerns:** keeping raw ingestion apart from analytics transforms makes failures easy to trace.
- **Secrets management:** database credentials live in `.env` and Streamlit Secrets, never in the repo.

## Limitations and next steps

- Airflow runs locally in Docker, so new data arrives only while it is running. Moving Airflow to a hosted environment would make refreshes fully automatic.
- Each run takes a few minutes because rows are upserted one at a time over the network. A batch insert would speed it up.
- The API returns only the last 7 days, so history builds up over time. A one-off historical backfill would fix this.
- Planned: failure alerts (email/Telegram), dbt models with tests, and GitHub Actions CI.

## Data source

[Open-Meteo](https://open-meteo.com/) free weather API (no API key required).