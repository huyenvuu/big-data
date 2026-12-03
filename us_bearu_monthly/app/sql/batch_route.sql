-- Batch view: what is normal for each route, over the latest three calendar years
SELECT
    Origin AS origin,
    Dest AS dest,
    COUNT(*) AS flights,
    AVG(CASE WHEN Cancelled = 1 THEN 1.0 ELSE 0.0 END) AS cancel_rate,
    AVG(DepDel15) AS dep_delay15_rate,
    AVG(DepDelay) AS avg_dep_delay_minutes
FROM {flights}
WHERE Year >= (SELECT MAX(Year) - 2 FROM {flights})
GROUP BY Origin, Dest
