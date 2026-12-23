# building-telemetry-platform

A telemetry platform for building sensors, designed for 500–1,000 devices that report temperature, humidity and CO2.

Status: pass 2 – device simulator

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

## Architecture

## Goals

## Cost

## Testing
