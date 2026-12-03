-- Real-time view in the same shape as batch_daily.
-- Counts cover only the flights the API returned, so compare rates rather than totals.
SELECT
    flight_date,
    COUNT(*) AS flights,
    SUM(CASE WHEN flight_status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled,
    SUM(CASE WHEN flight_status = 'diverted' THEN 1 ELSE 0 END) AS diverted,
    SUM(departed) AS departures,
    SUM(CASE WHEN departed = 1 AND departure_delay_minutes >= 15 THEN 1 ELSE 0 END) AS dep_delayed15
FROM {speed_flights}
GROUP BY flight_date
