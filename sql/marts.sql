DROP TABLE IF EXISTS gold_tower_daily;
CREATE TABLE gold_tower_daily AS
SELECT tower_id, substr(timestamp,1,10) AS day, COUNT(*) AS measurements,
       AVG(users_connected) AS avg_users, MAX(users_connected) AS peak_users,
       AVG(download_speed) AS avg_download, AVG(upload_speed) AS avg_upload,
       AVG(latency) AS avg_latency, SUM(congestion) AS congested_samples,
       AVG(congestion) AS congestion_share
FROM silver_kpi GROUP BY tower_id, substr(timestamp,1,10);
CREATE UNIQUE INDEX gold_tower_daily_key ON gold_tower_daily(tower_id,day);
DROP TABLE IF EXISTS gold_weather_daily;
CREATE TABLE gold_weather_daily AS
SELECT substr(timestamp,1,10) AS day, weather, COUNT(*) AS measurements,
       COUNT(DISTINCT tower_id) AS towers, AVG(latency) AS avg_latency,
       AVG(download_speed) AS avg_download, AVG(congestion) AS congestion_share
FROM silver_kpi GROUP BY substr(timestamp,1,10), weather;
CREATE UNIQUE INDEX gold_weather_daily_key ON gold_weather_daily(day,weather);
DROP TABLE IF EXISTS gold_enriched_hourly;
CREATE TABLE gold_enriched_hourly AS
SELECT k.*, w.temperature_2m, w.precipitation, w.wind_speed_10m,
       w.relative_humidity_2m, c.day_type, c.is_workday
FROM silver_kpi k
LEFT JOIN silver_weather w ON k.timestamp=w.timestamp
LEFT JOIN silver_calendar c ON substr(k.timestamp,1,10)=c.day;
CREATE UNIQUE INDEX gold_enriched_hourly_key ON gold_enriched_hourly(tower_id,timestamp);
DROP TABLE IF EXISTS gold_network_hourly;
CREATE TABLE gold_network_hourly AS
SELECT timestamp, COUNT(*) AS tower_count, exact_user_sum(users_connected) AS total_users,
       AVG(download_speed) AS avg_download, AVG(upload_speed) AS avg_upload,
       AVG(latency) AS avg_latency, SUM(congestion) AS congested_samples,
       AVG(congestion) AS congestion_share,
       MAX(temperature_2m) AS temperature_2m, MAX(precipitation) AS precipitation,
       MAX(wind_speed_10m) AS wind_speed_10m, MAX(relative_humidity_2m) AS relative_humidity_2m,
       MAX(day_type) AS day_type, MAX(is_workday) AS is_workday
FROM gold_enriched_hourly GROUP BY timestamp;
CREATE UNIQUE INDEX gold_network_hourly_key ON gold_network_hourly(timestamp);
