-- Serving layer: batch results up to the last day in the master dataset,
-- real-time results for every day after it. A day never comes from both layers.
SELECT flight_date, flights, cancelled, diverted, departures, dep_delayed15, 'batch' AS layer
FROM {batch_daily}
UNION ALL
SELECT flight_date, flights, cancelled, diverted, departures, dep_delayed15, 'speed' AS layer
FROM {speed_daily}
WHERE flight_date > (SELECT MAX(flight_date) FROM {batch_daily})
