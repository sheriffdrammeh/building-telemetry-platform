-- Measurements, dead letters and replay attempts.
-- Runs as telemetry_migrator, which owns the schema "telemetry". The roles are created
-- beforehand: locally by scripts/create_postgres_roles.py.

GRANT USAGE ON SCHEMA telemetry TO telemetry_consumer, telemetry_replay;
GRANT SELECT ON schema_migrations TO telemetry_consumer, telemetry_replay;

-- Wide columns first and text last, which avoids padding between them.
CREATE TABLE measurements (
    boot_id uuid NOT NULL,
    sequence_number bigint NOT NULL,
    measured_at timestamptz NOT NULL,
    -- The broker's clock. Retention uses it, because a device controls measured_at.
    enqueued_at timestamptz NOT NULL,
    -- Not real: values must come back exactly, or a resend would look like a conflict.
    temperature double precision NOT NULL,
    humidity double precision NOT NULL,
    co2 double precision NOT NULL,
    -- Device ids are ASCII. "C" keeps the index order the same on every system.
    device_id text COLLATE "C" NOT NULL,
    PRIMARY KEY (device_id, boot_id, sequence_number)
);

-- History of one device, and, read backwards, its latest value.
CREATE INDEX measurements_device_time ON measurements (device_id, measured_at);

CREATE TABLE dead_letters (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reason text NOT NULL,
    detail text NOT NULL,
    payload bytea,
    payload_size integer NOT NULL,
    payload_sha256 bytea NOT NULL,
    payload_prefix bytea,
    authenticated_device_id text,
    namespace text NOT NULL,
    event_hub text NOT NULL,
    partition_id text NOT NULL,
    event_offset text,
    event_sequence_number bigint NOT NULL,
    enqueued_at timestamptz NOT NULL,
    dead_lettered_at timestamptz NOT NULL DEFAULT now(),
    -- A payload above the size limit is replaced by its first bytes. Its reason can also
    -- be identity_error, because the identity is checked first.
    CHECK ((payload IS NULL) = (payload_prefix IS NOT NULL)),
    CHECK (reason <> 'payload_too_large' OR payload IS NULL),
    -- Identifies the event when it is delivered again. The emulator restarts its
    -- sequence numbers, and enqueued_at keeps those events apart.
    CONSTRAINT dead_letters_source UNIQUE
        (namespace, event_hub, partition_id, event_sequence_number, enqueued_at)
);

-- The dead letter itself never changes. Each replay adds a row here.
CREATE TABLE replay_attempts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dead_letter_id bigint NOT NULL REFERENCES dead_letters (id),
    run_id uuid NOT NULL,
    attempted_at timestamptz NOT NULL DEFAULT now(),
    result text NOT NULL
        CHECK (result IN ('stored', 'duplicate', 'conflict', 'rejected')),
    reason text,
    detail text,
    UNIQUE (dead_letter_id, run_id),
    CHECK ((reason IS NOT NULL) = (result IN ('conflict', 'rejected')))
);

-- A rejected message may be tried again by a later run. Any other result is final.
CREATE UNIQUE INDEX replay_attempts_final ON replay_attempts (dead_letter_id)
    WHERE result <> 'rejected';

GRANT SELECT, INSERT ON measurements TO telemetry_consumer, telemetry_replay;

-- ON CONFLICT needs to read the columns of the unique constraint. The consumer cannot
-- read the payloads.
GRANT INSERT ON dead_letters TO telemetry_consumer;
GRANT SELECT (namespace, event_hub, partition_id, event_sequence_number, enqueued_at)
    ON dead_letters TO telemetry_consumer;

GRANT SELECT ON dead_letters TO telemetry_replay;
GRANT SELECT, INSERT ON replay_attempts TO telemetry_replay;
