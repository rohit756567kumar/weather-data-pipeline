CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS raw.weather_daily (
    city            TEXT NOT NULL,
    weather_date    DATE NOT NULL,
    temp_max_c      NUMERIC,
    temp_min_c      NUMERIC,
    precipitation_mm NUMERIC,
    wind_max_kmh    NUMERIC,
    ingested_at     TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (city, weather_date)
);
