-- Станции с наибольшей долей перегрузки
SELECT * FROM gold_tower_daily ORDER BY congestion_share DESC, measurements DESC LIMIT 10;
-- Как задержка различается в зависимости от погоды в конкретный день
SELECT * FROM gold_weather_daily ORDER BY day, avg_latency DESC;
-- Карантин и его причины: проверка исходных данных и ошибок валидации
SELECT source, issues, payload FROM quarantine LIMIT 10;
-- Качество данных: мониторинг с явной опорной датой исторического воспроизведения
SELECT * FROM quality_monitor;
