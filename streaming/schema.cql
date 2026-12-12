CREATE KEYSPACE IF NOT EXISTS flight_uas
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};

CREATE TABLE IF NOT EXISTS flight_uas.delay_per_minute (
    airline text,
    flight_date date,
    window_start timestamp,
    total_flights bigint,
    delayed_flights bigint,
    avg_delay_minutes double,
    delay_rate double,
    PRIMARY KEY ((airline, flight_date), window_start)
) WITH CLUSTERING ORDER BY (window_start ASC);
