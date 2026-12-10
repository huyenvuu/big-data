// The serving store of the speed layer. Each table answers one question, and its partition key
// is what that question names: the windows of one airport, or of one airline, newest first.
// Writing a window again replaces it (same primary key), so a repeated micro-batch adds nothing.
CREATE KEYSPACE IF NOT EXISTS aero WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS aero.airport_windows (
  origin text, window_start timestamp, window_end timestamp,
  flights bigint, cancelled bigint, departures bigint, delayed15 bigint,
  avg_delay_minutes double, max_delay_minutes int, delay15_rate double, cancel_rate double,
  PRIMARY KEY ((origin), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

CREATE TABLE IF NOT EXISTS aero.airline_windows (
  airline text, window_start timestamp, window_end timestamp,
  flights bigint, cancelled bigint, departures bigint, delayed15 bigint,
  avg_delay_minutes double, max_delay_minutes int, delay15_rate double, cancel_rate double,
  PRIMARY KEY ((airline), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

CREATE TABLE IF NOT EXISTS aero.alerts (
  origin text, window_start timestamp, window_end timestamp,
  flights bigint, cancelled bigint, departures bigint, delayed15 bigint,
  avg_delay_minutes double, max_delay_minutes int, delay15_rate double, cancel_rate double,
  usual_delay15_rate double, usual_cancel_rate double,
  PRIMARY KEY ((origin), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);
