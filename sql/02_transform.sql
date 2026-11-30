-- Cleaned daily table
DROP TABLE IF EXISTS analytics.monthly_summary;
DROP TABLE IF EXISTS analytics.daily_weather;
CREATE TABLE analytics.daily_weather AS
SELECT
    city,
    weather_date,
    temp_max_c,
    temp_min_c,
    ROUND((temp_max_c + temp_min_c) / 2, 1) AS temp_avg_c,
    COALESCE(precipitation_mm, 0) AS precipitation_mm,
    wind_max_kmh,
    CASE WHEN COALESCE(precipitation_mm, 0) > 1 THEN TRUE ELSE FALSE END AS is_rainy,
    AVG(temp_max_c) OVER (
        PARTITION BY city ORDER BY weather_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS temp_max_7d_avg
FROM raw.weather_daily
WHERE temp_max_c IS NOT NULL AND temp_min_c IS NOT NULL;

-- Monthly summary for the dashboard
CREATE TABLE analytics.monthly_summary AS
SELECT
    city,
    DATE_TRUNC('month', weather_date)::DATE AS month,
    ROUND(AVG(temp_avg_c), 1) AS avg_temp_c,
    MAX(temp_max_c) AS hottest_c,
    MIN(temp_min_c) AS coldest_c,
    SUM(precipitation_mm) AS total_rain_mm,
    COUNT(*) FILTER (WHERE is_rainy) AS rainy_days
FROM analytics.daily_weather
GROUP BY city, DATE_TRUNC('month', weather_date);
