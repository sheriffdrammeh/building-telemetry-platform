# building-telemetry-platform

A telemetry platform for building sensors, designed for 500–1,000 devices that report temperature, humidity and CO2.

Status: pass 4 – local Kubernetes and autoscaling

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

## Local streaming chain

Simulator file → sender → Event Hubs emulator → consumer → one JSONL result per event. Requires Docker.

```sh
make up
uv run python -m telemetry_sim --sensors 20 --seed 42 --duration 600 --fault out_of_range=5x --output messages.jsonl
uv run python -m telemetry_pipeline.sender --input messages.jsonl
uv run python -m telemetry_pipeline.consumer --mode emulator --output results.jsonl --stop-after-idle 5
make test-integration
make down
```

`make up` accepts the [Event Hubs emulator license](https://github.com/Azure/azure-event-hubs-emulator-installer/blob/main/EMULATOR_EULA.txt).

- **Delivery:** processing is at-least-once when the process crashes or restarts, as long as the checkpoint store and the output file remain available. Events since the last checkpoint are processed again. Machine and power failures are not covered.
- **Start position:** a saved checkpoint always takes priority. `--start-position` applies only to partitions without one, and defaults to `earliest`. The choice for a new consumer group in Azure is decided in the Azure pass.
- **Output:** results are appended, because a restarted consumer continues after its checkpoint.
- **Restarting the emulator:** it loses its events when it stops. Use `make down` and `make up`, which also clear the checkpoints.
- **Device identity:** `--mode cloud` trusts only the identity that IoT Hub adds, never a property the device can set. This is verified against the SDK, but must also be confirmed against a real IoT Hub in the Azure pass.

## Local Kubernetes

Runs the consumer in a [kind](https://kind.sigs.k8s.io/) cluster, scaled from 1 to 16 pods by [KEDA](https://keda.sh/). Requires Docker, kind, kubectl and [Helm](https://helm.sh/).

```sh
make up
make cluster-up
make deploy
make test-scaling
make cluster-down
make down
```

- **Scaling test:** `make test-scaling` first proves that KEDA reads the checkpoints the consumer writes. It then builds a backlog, and checks that the partitions spread over several pods, that no message is lost and that the consumer scales back to 1. It takes about 4 minutes and leaves its test values deployed; `make deploy` restores the normal ones.
- **Shared consumer group:** run `make cluster-down` before `make test-integration` or a local consumer. They would compete with the pods for the same partitions.
- **KEDA version:** kind uses 2.21.0 and Azure will use 2.21.2. Azurite does not support the storage API version of newer KEDA releases yet, and 2.21.0 lacks security fixes. See [ADR 002](docs/architecture/adr-002-consumer-scaling-and-liveness.md).
- **Emulator hosts:** `TELEMETRY_EMULATOR_HOST` and `TELEMETRY_AZURITE_HOST` change the hosts in emulator mode. They accept only an IPv4 address or a lowercase name without dots, so that this mode, which trusts spoofable identities, cannot be pointed at an Azure service by name.

## Architecture

- [ADR 001: Message format and idempotency](docs/architecture/adr-001-message-format-and-idempotency.md)
- [ADR 002: Consumer scaling and liveness](docs/architecture/adr-002-consumer-scaling-and-liveness.md)

## Goals

## Cost

## Testing
