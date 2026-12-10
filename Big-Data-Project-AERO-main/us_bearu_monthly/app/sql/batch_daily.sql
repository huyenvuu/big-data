-- Batch view: one row per day, recomputed from the whole master dataset
SELECT
    FlightDate AS flight_date,
    COUNT(*) AS flights,
    SUM(CASE WHEN Cancelled = 1 THEN 1 ELSE 0 END) AS cancelled,
    SUM(CASE WHEN Diverted = 1 THEN 1 ELSE 0 END) AS diverted,
    COUNT(DepDel15) AS departures,
    SUM(CASE WHEN DepDel15 = 1 THEN 1 ELSE 0 END) AS dep_delayed15,
    AVG(DepDelay) AS avg_dep_delay_minutes,
    SUM(CASE WHEN CancellationCode = 'A' THEN 1 ELSE 0 END) AS cancelled_carrier,
    SUM(CASE WHEN CancellationCode = 'B' THEN 1 ELSE 0 END) AS cancelled_weather,
    SUM(CASE WHEN CancellationCode = 'C' THEN 1 ELSE 0 END) AS cancelled_nas,
    SUM(CASE WHEN CancellationCode = 'D' THEN 1 ELSE 0 END) AS cancelled_security
FROM {flights}
GROUP BY FlightDate
