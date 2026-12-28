-- Alerts, and the state that decides them. ADR 004 explains the design.
-- Runs as telemetry_migrator. `make up` creates the role telemetry_alerting beforehand.

GRANT USAGE ON SCHEMA telemetry TO telemetry_alerting;
GRANT SELECT ON schema_migrations TO telemetry_alerting;

-- How far each partition has been applied and watched. One row per partition. The
-- namespace is not part of the key: locally the same event hub has two host names.
CREATE TABLE alert_partitions (
    event_hub text NOT NULL,
    partition_id text NOT NULL,
    -- The last event whose effect is in the tables below. Null until the first one.
    applied_sequence_number bigint,
    applied_enqueued_at timestamptz,
    -- Broker time. Silence only counts between these two: all events in between are known.
    watched_from timestamptz,
    watched_until timestamptz,
    PRIMARY KEY (event_hub, partition_id),
    CHECK ((applied_sequence_number IS NULL) = (applied_enqueued_at IS NULL)),
    CHECK ((watched_from IS NULL) = (watched_until IS NULL)),
    CHECK (watched_from <= watched_until)
);

-- The current state of each device. One row per device, however many alerts it has had.
-- fillfactor leaves room to update a row in place, without touching the index.
CREATE TABLE alert_devices (
    device_id text COLLATE "C" PRIMARY KEY,
    event_hub text NOT NULL,
    partition_id text NOT NULL,
    monitored boolean NOT NULL,
    -- The broker's clock, never the device's.
    last_seen_at timestamptz NOT NULL,
    -- The newest message of the current boot. Other messages do not affect CO2 alerts.
    boot_id uuid NOT NULL,
    sequence_number bigint NOT NULL,
    measured_at timestamptz NOT NULL,
    -- Boots that were replaced less than 15 minutes ago, with the time of replacement.
    superseded_boots jsonb NOT NULL,
    -- Since when CO2 has been above the opening level, or, while an alert is open,
    -- below the closing level. On the device's clock.
    co2_run_since timestamptz,
    co2_open boolean NOT NULL,
    co2_episode bigint NOT NULL,
    offline_open boolean NOT NULL,
    offline_episode bigint NOT NULL
) WITH (fillfactor = 50);

-- Every opened and closed alert. Append-only. A later notifier reads its work from here,
-- so this is also the outbox.
CREATE TABLE alert_transitions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id text COLLATE "C" NOT NULL,
    alert_type text NOT NULL CHECK (alert_type IN ('co2_high', 'offline')),
    -- 1, 2, 3 ... per device and type.
    episode bigint NOT NULL CHECK (episode > 0),
    transition text NOT NULL CHECK (transition IN ('opened', 'closed')),
    close_reason text CHECK (close_reason IN ('recovered', 'decommissioned')),
    -- Broker time: when the triggering event was enqueued, or when the silence became
    -- too long. Retention uses it, because a device controls its own clock.
    triggered_at timestamptz NOT NULL,
    -- When the condition began. The device's clock for co2_high, the broker's for offline.
    condition_since timestamptz,
    -- The message that triggered it. Null if the trigger was silence or an operator.
    boot_id uuid,
    sequence_number bigint,
    measured_at timestamptz,
    co2 double precision,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- Each transition exists once. The consumer inserts without ON CONFLICT: a violation
    -- would mean that its locking is broken, and must not go unnoticed.
    CONSTRAINT alert_transitions_once
        UNIQUE (device_id, alert_type, episode, transition),
    CHECK ((close_reason IS NOT NULL) = (transition = 'closed'))
);

GRANT SELECT, INSERT, UPDATE ON alert_partitions, alert_devices TO telemetry_alerting;
GRANT SELECT, INSERT ON alert_transitions TO telemetry_alerting;
