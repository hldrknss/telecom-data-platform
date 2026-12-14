-- смотрю станции и факторы: погода, час, тип дня.
-- 31.01 в данных всего один час, поэтому везде отсекаю его фильтром по дате,
-- иначе неполный день тянет средние вниз.
-- час беру substr, а не strftime: strftime уводит время в utc, а метки уже локальные.

-- станции: отличаются ли между собой по нагрузке / задержке / перегрузкам
select tower_id, count(*) hours, avg(users_connected) avg_users, max(users_connected) peak_users,
       avg(download_speed) avg_download, avg(upload_speed) avg_upload, avg(latency) avg_latency,
       sum(congestion) congested, avg(congestion) congestion_share
from gold_enriched_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by tower_id order by cast(tower_id as integer);

-- станции x тип дня: есть ли реакция станций на рабочие/выходные
select t.tower_id, c.day_type, avg(t.avg_users) avg_users, avg(t.avg_latency) avg_latency,
       avg(t.congestion_share) congestion_share
from gold_tower_daily t join silver_calendar c on c.day = t.day
where t.measurements = 24
group by t.tower_id, c.day_type
order by cast(t.tower_id as integer), c.day_type;

-- профиль по часу суток: есть ли суточный ход нагрузки
select substr(timestamp,12,2) h, count(distinct substr(timestamp,1,10)) days,
       avg(total_users) users, avg(avg_latency) lat, avg(congestion_share) cong
from gold_network_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by h order by h;

-- тип дня: рабочие / выходные / праздники
select day_type, count(*) hours, count(distinct substr(timestamp,1,10)) days,
       avg(total_users) users, avg(avg_latency) lat, avg(congestion_share) cong
from gold_network_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by day_type order by day_type;

-- температура бинами. days показываю специально: последний бин набран из одного дня,
-- поэтому доверительным интервалам по часам там верить нельзя
select case when temperature_2m < -5 then '[-10,-5)'
            when temperature_2m <  0 then '[-5,0)'
            when temperature_2m <  5 then '[0,5)'
            else '[5,10)' end bin,
       count(*) hours, count(distinct substr(timestamp,1,10)) days,
       avg(total_users) users, avg(avg_latency) lat
from gold_network_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by bin order by bin;

-- осадки: были / не было
select case when precipitation > 0 then 'wet' else 'dry' end g,
       count(*) hours, count(distinct substr(timestamp,1,10)) days,
       avg(total_users) users, avg(avg_latency) lat
from gold_network_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by g order by g;

-- корреляции одним запросом: раскладываю показатели в строки и соединяю по часу.
-- r_crit — порог, ниже которого |r| не отличим от нуля при этом n
with base as (
  select * from gold_network_hourly where substr(timestamp,1,10) < '2025-01-31'
), long as (
  select timestamp, 'kpi' grp, 'users' k, cast(total_users as real) v from base
  union all select timestamp, 'kpi', 'download', avg_download from base
  union all select timestamp, 'kpi', 'upload', avg_upload from base
  union all select timestamp, 'kpi', 'latency', avg_latency from base
  union all select timestamp, 'kpi', 'congestion', congestion_share from base
  union all select timestamp, 'weather', 'temp', temperature_2m from base
  union all select timestamp, 'weather', 'precip', precipitation from base
  union all select timestamp, 'weather', 'wind', wind_speed_10m from base
  union all select timestamp, 'weather', 'humid', relative_humidity_2m from base
)
select a.k kpi, b.k factor, count(*) n,
       round((avg(a.v*b.v) - avg(a.v)*avg(b.v)) /
             (sqrt(avg(a.v*a.v) - avg(a.v)*avg(a.v)) *
              sqrt(avg(b.v*b.v) - avg(b.v)*avg(b.v))), 3) r,
       round(1.96 / sqrt(count(*)), 3) r_crit
from long a join long b on a.timestamp = b.timestamp
where (a.grp='kpi' and b.grp='weather')
   or (a.grp='kpi' and b.grp='kpi' and a.k < b.k)
group by a.k, b.k order by abs(r) desc;

-- откуда взялось правило перегрузки: доля congestion=1 по бинам нагрузки.
-- ниже 800 флаг всегда 0, выше — резко появляется (ступенька, а не наклон)
select (users_connected/200)*200 users_bin, count(*) hours,
       sum(congestion) congested, avg(congestion) share
from gold_enriched_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by users_bin order by users_bin;

-- то же по задержке: ступенька на 150 мс
select (latency/50)*50 latency_bin, count(*) hours,
       sum(congestion) congested, avg(congestion) share
from gold_enriched_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by latency_bin order by latency_bin;

-- проверка правила на всех строках: таблица "правило vs факт".
-- если правило точное, останутся только (0,0) и (1,1); (1,0)/(0,1) были бы расхождениями
select case when users_connected > 800 and latency > 150 then 1 else 0 end rule,
       congestion fact, count(*) hours
from gold_enriched_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by rule, fact order by rule, fact;

-- качество: неполные дни (их не берём в сравнения)
select substr(timestamp,1,10) day, count(*) hours
from gold_network_hourly group by day having hours < 24;

-- качество: часы, где станции не сошлись в категории weather
select count(*) conflicted_hours from (
  select timestamp from gold_enriched_hourly
  where substr(timestamp,1,10) < '2025-01-31'
  group by timestamp having count(distinct weather) > 1
);

-- качество: категория weather не связана с осадками — доля сухих часов
-- одинакова (~0.79) для любой категории, значит категорию нельзя использовать как признак
select weather, count(*) hours,
       avg(case when precipitation = 0 then 1.0 else 0.0 end) share_dry
from gold_enriched_hourly
where substr(timestamp,1,10) < '2025-01-31'
group by weather order by weather;

-- дневной ряд для графика; для сравнений беру только строки с hours = 24
select substr(timestamp,1,10) day, max(day_type) day_type, count(*) hours,
       avg(total_users) users, avg(avg_latency) lat, sum(congested_samples) congested
from gold_network_hourly group by day order by day;