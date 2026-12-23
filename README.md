# building-telemetry-platform

A telemetry platform for building sensors, designed for 500–1,000 devices that report temperature, humidity and CO2.

Status: pass 3 – local streaming chain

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

## Architecture

## Goals

## Cost

## Testing
