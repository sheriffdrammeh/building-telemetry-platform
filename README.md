# building-telemetry-platform

A telemetry platform for building sensors, designed for 500–1,000 devices that report temperature, humidity and CO2.

Status: pass 6 – alerts for high CO2 and silent sensors

## Running the tests

Requires [uv](https://docs.astral.sh/uv/).

```sh
make test
```

## Simulator

The simulator generates a deterministic stream of messages from 1–1,000 sensors as JSONL, with optional fault injection, for testing the pipeline.

```sh
uv run python -m telemetry_sim --sensors 10 --seed 42 --duration 3600 --fault duplicate=5x
```

`injected_fault` and `sent_at` are simulator metadata that the platform must never read.

`--scenario offline=2x` lets two sensors be silent for 45 to 60 minutes, and `--scenario co2_high=2x` gives two rooms high CO2. `--answer-key FILE` writes when. Without a scenario, a seed gives the same output as before, byte for byte.

## Local streaming chain

Simulator file → sender → Event Hubs emulator → consumer → PostgreSQL. Valid messages go to `measurements`, rejected ones to `dead_letters`. Requires Docker.

```sh
make up
uv run python -m telemetry_sim --sensors 20 --seed 42 --duration 600 --fault out_of_range=5x --output messages.jsonl
uv run python -m telemetry_pipeline.sender --input messages.jsonl
uv run python -m telemetry_pipeline.consumer --mode emulator --stop-after-idle 5
make test-integration
make down
```

`make up` accepts the [Event Hubs emulator license](https://github.com/Azure/azure-event-hubs-emulator-installer/blob/main/EMULATOR_EULA.txt).

- **Delivery:** at-least-once, and stored once. The consumer commits a batch before its checkpoint, so a crash repeats events instead of losing them, and the primary key on `(device_id, boot_id, sequence_number)` removes the repeats. See [ADR 003](docs/architecture/adr-003-storage-and-dead-letters.md).
- **Conflicts:** a message that reuses a key with different values goes to `dead_letters` as `message_key_conflict`.
- **Database outages:** the consumer keeps retrying, and writes no checkpoint until the batch is stored.
- **Start position:** a saved checkpoint always takes priority. `--start-position` applies only to partitions without one, and defaults to `earliest`. The choice for a new consumer group in Azure is decided in the Azure pass.
- **Restarting the emulator:** it loses its events when it stops. Use `make down` and `make up`, which also clear the checkpoints and the database.
- **Cloud mode:** `--mode cloud` exits with an error until the Azure pass adds the database connection.
- **Device identity:** cloud mode trusts only the identity that IoT Hub adds, never a property the device can set. This is verified against the SDK, but must also be confirmed against a real IoT Hub in the Azure pass.

### Database

The PostgreSQL port is published only on `127.0.0.1:15432`, so other machines cannot reach it. Containers and kind pods use `postgres:15432` on the Docker network instead. The port is not the usual 5432, because another project may use that. `make up` creates a random password for each role in `.secrets/postgres/`, which Git and Docker ignore, and then applies the migrations in `src/telemetry_pipeline/migrations/`. If you delete the password files, run `make down` before `make up`: the old database still has the old passwords.

`TELEMETRY_POSTGRES_HOST` and `TELEMETRY_POSTGRES_PASSWORD_FILE` change the host and the path of the password file.

### Replaying dead letters

After a validation bug is fixed, validate the rejected messages again:

```sh
uv run python -m telemetry_pipeline.replay --mode emulator --dry-run
uv run python -m telemetry_pipeline.replay --mode emulator --reason schema_violation
```

A replay uses the original authenticated identity and enqueued time, and running it twice is safe. `identity_mismatch` also needs `--include-identity-mismatch`, because it may be a spoofing attempt.

## Alerting

A second consumer reads the same events, and records in `alert_transitions` when an alert opens and closes:

- **`co2_high`** opens after 10 minutes above 1000 ppm, and closes after 10 minutes below 800 ppm. 1000 ppm indicates insufficient ventilation. It is not a health limit.
- **`offline`** opens when a sensor has sent nothing for 20 minutes, and closes with its next message.

```sh
uv run python -m telemetry_pipeline.alerting --mode emulator
uv run python -m telemetry_pipeline.decommission --mode emulator --device sensor-0042
```

Each transition is recorded once, however often the events are delivered. Late messages do not change a CO2 alert, and silence does not count while the consumer is stopped or behind. After such a pause, a dead sensor is therefore reported up to 20 minutes later. There are no notifications yet. See [ADR 004](docs/architecture/adr-004-alerting.md) for the rules and their limits.

The second command is for a sensor that was removed. It closes the open alerts of the sensor and stops monitoring it.

## Local Kubernetes

Runs both consumers in a [kind](https://kind.sigs.k8s.io/) cluster, each scaled from 1 to 16 pods by [KEDA](https://keda.sh/). Requires Docker, kind, kubectl and [Helm](https://helm.sh/).

```sh
make up
make cluster-up
make deploy
make test-scaling
make cluster-down
make down
```

- **Scaling test:** `make test-scaling` first proves that KEDA reads the checkpoints the consumer writes. It then builds a backlog, and checks that the partitions spread over several pods, that exactly the messages that were sent are stored, and that the consumer scales back to 1. A second test moves the partitions of the alerting consumer between pods, and checks every alert. The last one stops the database for more than 3 minutes and checks that no pod restarts. Together they take about 10 minutes. It leaves its test values deployed; `make deploy` restores the normal ones.
- **Shared consumer groups:** run `make cluster-down` before `make test-integration` or a local consumer. They would compete with the pods for the same partitions.
- **KEDA version:** kind uses 2.21.0 and Azure will use 2.21.2. Azurite does not support the storage API version of newer KEDA releases yet, and 2.21.0 lacks security fixes. See [ADR 002](docs/architecture/adr-002-consumer-scaling-and-liveness.md).
- **Emulator hosts:** `TELEMETRY_EMULATOR_HOST`, `TELEMETRY_AZURITE_HOST` and `TELEMETRY_POSTGRES_HOST` change the hosts in emulator mode. They accept only an IPv4 address or a lowercase name without dots, so that this mode, which trusts spoofable identities, cannot be pointed at an Azure service by name.

## Architecture

- [ADR 001: Message format and idempotency](docs/architecture/adr-001-message-format-and-idempotency.md)
- [ADR 002: Consumer scaling and liveness](docs/architecture/adr-002-consumer-scaling-and-liveness.md)
- [ADR 003: Storage and dead letters](docs/architecture/adr-003-storage-and-dead-letters.md)
- [ADR 004: Alerting](docs/architecture/adr-004-alerting.md)

## Goals

## Cost

## Testing
