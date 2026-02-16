CREATE DATABASE IF NOT EXISTS lab2_analytics;

CREATE EXTERNAL TABLE IF NOT EXISTS lab2_analytics.hourly_trips (
  pickup_zone STRING,
  hour_of_day INT,
  trip_count BIGINT,
  avg_fare DOUBLE,
  avg_duration_min DOUBLE,
  p90_fare DOUBLE
)
STORED AS PARQUET
LOCATION 's3://dsba6190-yourname-lab2/aggregated/hourly/'
TBLPROPERTIES ('classification' = 'parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS lab2_analytics.daily_summary (
  pickup_zone STRING,
  total_revenue DOUBLE,
  trip_volume BIGINT
)
PARTITIONED BY (date STRING)
STORED AS PARQUET
LOCATION 's3://dsba6190-yourname-lab2/aggregated/daily_summary/'
TBLPROPERTIES ('classification' = 'parquet');

MSCK REPAIR TABLE lab2_analytics.daily_summary;
