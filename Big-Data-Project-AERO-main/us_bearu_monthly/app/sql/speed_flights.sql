-- Real-time view: the latest known state of each US domestic flight.
-- The producer polls repeatedly, so one flight appears many times in the raw events.
SELECT
    flight_date,
    flight_status,
    airline_iata,
    flight_iata,
    origin,
    dest,
    scheduled_departure,
    departure_delay_minutes,
    arrival_delay_minutes,
    departed,
    ingested_at
FROM (
    SELECT
        CAST(e.flight_date AS DATE) AS flight_date,
        e.flight_status,
        e.airline.iata AS airline_iata,
        e.flight.iata AS flight_iata,
        e.departure.iata AS origin,
        e.arrival.iata AS dest,
        e.departure.scheduled AS scheduled_departure,
        e.departure.delay AS departure_delay_minutes,
        e.arrival.delay AS arrival_delay_minutes,
        CASE
            WHEN e.departure.actual IS NOT NULL OR e.flight_status IN ('active', 'landed') THEN 1
            ELSE 0
        END AS departed,
        e.ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY e.flight_date, e.flight.iata, e.departure.iata, e.departure.scheduled
            ORDER BY e.ingested_at DESC
        ) AS recency
    FROM {speed_events} AS e
    JOIN {batch_airport} AS o ON e.departure.iata = o.airport
    JOIN {batch_airport} AS d ON e.arrival.iata = d.airport
    -- A codeshare is the same aircraft sold under another flight number
    WHERE e.flight.codeshared IS NULL
) AS ranked
WHERE recency = 1
