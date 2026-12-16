-- 10 станция-дней с наибольшей долей перегрузок
SELECT * FROM gold_tower_daily ORDER BY congestion_share DESC, measurements DESC LIMIT 10;

-- Задержка по дням в разрезе категории weather из исходного CSV
SELECT * FROM gold_weather_daily ORDER BY day, avg_latency DESC;

-- Ошибки валидации и битые записи из карантина
SELECT source, issues, payload FROM quarantine LIMIT 10;

-- Мониторинг качества данных
SELECT * FROM quality_monitor;

-- Проверка покрытия после джойнов (погода и календарь)
SELECT COUNT(*) AS kpi_rows, COUNT(temperature_2m) AS weather_matched,
       COUNT(day_type) AS calendar_matched FROM gold_enriched_hourly;

-- Почасовые метрики по всему городу
SELECT * FROM gold_network_hourly ORDER BY timestamp LIMIT 10;
