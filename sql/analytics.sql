-- 31.01 в данных только один час, поэтому в дневных сравнениях его не учитываем

-- станции
select tower_id, count(*) hours, avg(users_connected) avg_users, max(users_connected) peak_users,
       avg(download_speed) avg_download, avg(upload_speed) avg_upload, avg(latency) avg_latency,
       sum(congestion) congested, avg(congestion) congestion_share
from gold_enriched_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by tower_id order by avg_users desc;

-- станции x тип дня
select t.tower_id, c.day_type, avg(t.avg_users) avg_users, avg(t.avg_latency) avg_latency,
       avg(t.congestion_share) congestion_share
from gold_tower_daily t join silver_calendar c on c.day = t.day
where t.measurements = 24
group by t.tower_id, c.day_type
order by cast(t.tower_id as integer), c.day_type;

-- профиль по часу суток; час берём substr, а не strftime (sqlite уводит в utc)
select substr(timestamp,12,2) h, avg(total_users) users, avg(avg_download) dl,
       avg(avg_latency) lat, avg(congestion_share) cong
from gold_network_hourly group by h order by h;

-- станции x час, для heatmap
select tower_id, substr(timestamp,12,2) h, avg(users_connected) users,
       avg(latency) lat, avg(congestion) cong
from gold_enriched_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by tower_id, h order by cast(tower_id as integer), h;

-- тип дня
select day_type, count(*) hours, avg(total_users) users, avg(avg_download) dl,
       avg(avg_latency) lat, avg(congestion_share) cong
from gold_network_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by day_type order by day_type;

-- выгрузка для корреляций (погоду берём из network_hourly, чтобы не дублировать её на 5 станций)
select timestamp, total_users, avg_download, avg_upload, avg_latency, congestion_share,
       temperature_2m, precipitation, wind_speed_10m, relative_humidity_2m, day_type
from gold_network_hourly order by timestamp;

-- температура бинами
select case when temperature_2m < -5 then 'a' when temperature_2m < 0 then 'b'
            when temperature_2m < 5 then 'c' else 'd' end bin,
       count(*) hours, avg(total_users) users, avg(avg_latency) lat, avg(congestion_share) cong
from gold_network_hourly group by bin order by bin;

-- осадки: были / не было
select case when precipitation > 0 then 'wet' else 'dry' end g,
       count(*) hours, avg(total_users) users, avg(avg_latency) lat, avg(congestion_share) cong
from gold_network_hourly group by g;

-- сколько часов станции не сошлись в категории weather из csv
select count(*) from (
  select timestamp from gold_enriched_hourly group by timestamp having count(distinct weather) > 1
);

-- топ часов по задержке
select timestamp, avg_latency, congestion_share, total_users, temperature_2m, precipitation, day_type
from gold_network_hourly order by avg_latency desc limit 10;

-- дневной ряд
select substr(timestamp,1,10) day, max(day_type) day_type, count(*) hours,
       avg(total_users) users, avg(avg_latency) lat, sum(congested_samples) congested
from gold_network_hourly group by day order by day;