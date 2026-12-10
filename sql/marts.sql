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
DROP TABLE IF EXISTS gold_region_daily;
CREATE TABLE gold_region_daily AS
SELECT i.region, i.technology, substr(k.timestamp,1,10) AS day,
       COUNT(*) AS measurements, COUNT(DISTINCT k.tower_id) AS towers,
       AVG(k.latency) AS avg_latency, AVG(k.congestion) AS congestion_share
FROM silver_kpi k JOIN silver_infra i ON k.tower_id=i.cell_id
GROUP BY i.region,i.technology,substr(k.timestamp,1,10);
DROP TABLE IF EXISTS gold_incident_daily;
CREATE TABLE gold_incident_daily AS
SELECT cell_id, substr(event_timestamp,1,10) AS day, severity, COUNT(*) AS incidents
FROM silver_events GROUP BY cell_id,substr(event_timestamp,1,10),severity;
