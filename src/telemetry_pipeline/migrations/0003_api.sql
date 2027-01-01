-- The read-only API. ADR 005 explains the design.
-- Runs as telemetry_migrator. `make up` creates the role telemetry_api beforehand.

GRANT USAGE ON SCHEMA telemetry TO telemetry_api;
GRANT SELECT ON schema_migrations, measurements, alert_transitions TO telemetry_api;

-- Not the position, the boots and the other internal state of the alerting consumer.
GRANT SELECT (
    device_id, monitored, last_seen_at, co2_open, co2_episode, offline_open, offline_episode
) ON alert_devices TO telemetry_api;

-- The history needs an order for rows with the same time. Without it, a device whose clock
-- stands still would have all its rows read and sorted for each page. boot_id is left out,
-- because it would make the index much larger and hardly ever matters.
CREATE INDEX measurements_history ON measurements (device_id, measured_at, sequence_number);
DROP INDEX measurements_device_time;

-- The alerts of one device in a range, without reading its older ones.
CREATE INDEX alert_transitions_history
    ON alert_transitions (device_id, alert_type, triggered_at, id)
    WHERE transition = 'opened';
