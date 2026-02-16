-- Query A: Top zones by volume
SELECT pickup_zone, SUM(trip_count) AS total_trips
FROM lab2_analytics.hourly_trips
GROUP BY pickup_zone
ORDER BY total_trips DESC
LIMIT 10;

-- Query B: Average fare by hour
SELECT hour_of_day, ROUND(AVG(avg_fare), 2) AS mean_fare
FROM lab2_analytics.hourly_trips
GROUP BY hour_of_day
ORDER BY hour_of_day;

-- Query C1: No partition filter (baseline scan)
SELECT pickup_zone, SUM(total_revenue) AS revenue
FROM lab2_analytics.daily_summary
GROUP BY pickup_zone
ORDER BY revenue DESC
LIMIT 5;

-- Query C2: With partition filter (pruned scan)
SELECT pickup_zone, SUM(total_revenue) AS revenue
FROM lab2_analytics.daily_summary
WHERE date = '2023-01-15'
GROUP BY pickup_zone
ORDER BY revenue DESC
LIMIT 5;
