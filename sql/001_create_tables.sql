CREATE DATABASE IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.weather_raw
(
    city  LowCardinality(String),
    ts  DateTime('Europe/Moscow'),
    temperature Float32,
    ingested_at DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (city, ts);
