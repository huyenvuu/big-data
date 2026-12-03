-- Batch view: airports in the US domestic network. It defines the scope of the speed layer.
SELECT
    Origin AS airport,
    COUNT(*) AS departures
FROM {flights}
WHERE Year >= (SELECT MAX(Year) - 2 FROM {flights})
GROUP BY Origin
