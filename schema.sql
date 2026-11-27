CREATE TABLE stream_progress (
    stream text PRIMARY KEY,
    max_event_time timestamptz
);

INSERT INTO stream_progress (stream) VALUES ('delivery-events');

CREATE TABLE events (
    event_id text PRIMARY KEY,
    order_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('in_transit', 'delivered')),
    event_time timestamptz NOT NULL,
    processing_time timestamptz NOT NULL DEFAULT clock_timestamp(),
    kafka_offset bigint NOT NULL,
    late boolean NOT NULL
);

CREATE INDEX events_time_idx ON events (event_time);

CREATE VIEW delivery_windows AS
SELECT
    date_bin(INTERVAL '5 minutes', e.event_time, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS window_start,
    COUNT(*) FILTER (WHERE e.status = 'delivered' AND NOT e.late) AS on_time,
    COUNT(*) FILTER (WHERE e.status = 'delivered' AND e.late) AS late,
    COUNT(*) FILTER (WHERE e.status = 'delivered') AS total
FROM events AS e
GROUP BY 1;

CREATE VIEW daily_deliveries AS
SELECT (event_time AT TIME ZONE 'Europe/Moscow')::date AS report_day, COUNT(*) AS deliveries
FROM events
WHERE status = 'delivered'
GROUP BY 1;
