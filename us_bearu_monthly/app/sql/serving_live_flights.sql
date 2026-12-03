-- Serving layer: each live flight next to the history of its route
SELECT
    s.flight_date,
    s.flight_status,
    s.airline_iata,
    s.flight_iata,
    s.origin,
    s.dest,
    s.scheduled_departure,
    s.departure_delay_minutes,
    s.arrival_delay_minutes,
    s.departed,
    r.flights AS route_flights,
    r.dep_delay15_rate AS route_dep_delay15_rate,
    r.cancel_rate AS route_cancel_rate,
    r.avg_dep_delay_minutes AS route_avg_dep_delay_minutes,
    s.departure_delay_minutes - r.avg_dep_delay_minutes AS minutes_above_route_average,
    s.ingested_at
FROM {speed_flights} AS s
LEFT JOIN {batch_route} AS r ON s.origin = r.origin AND s.dest = r.dest
