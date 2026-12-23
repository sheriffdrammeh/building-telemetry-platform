"""Send a simulator file to the local emulator, in the role of IoT Hub.

    uv run python -m telemetry_pipeline.sender --input FILE [--speed 0]

Emulator only. The authenticated identity is sent as an application property,
which the consumer trusts in emulator mode and never in cloud mode.
"""

import argparse
import json
import math
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime

from azure.eventhub import EventData, EventDataBatch, EventHubProducerClient
from azure.eventhub.exceptions import EventHubError

from telemetry_pipeline.identity import IDENTITY_KEY
from telemetry_pipeline.settings import EMULATOR_CONNECTION_STRING, EVENT_HUB

# Limits how much is held in memory when many devices have an open batch.
MAX_BUFFERED_EVENTS = 1000


class SenderError(Exception):
    """The input cannot be sent."""


@dataclass(frozen=True, slots=True)
class Message:
    authenticated_device_id: str
    payload: str
    sent_at: datetime  # Only for pacing. Never sent.


def read_messages(lines: Iterable[str]) -> Iterator[Message]:
    """Read simulator lines. injected_fault is deliberately never looked at."""
    for number, line in enumerate(lines, start=1):
        try:
            envelope = json.loads(line)
            yield Message(
                authenticated_device_id=envelope["authenticated_device_id"],
                payload=envelope["payload"],
                sent_at=datetime.fromisoformat(envelope["sent_at"]),
            )
        except (ValueError, KeyError, TypeError) as exc:
            raise SenderError(f"line {number} is not a simulator message") from exc


def to_event(message: Message) -> EventData:
    event = EventData(message.payload)
    event.properties = {IDENTITY_KEY: message.authenticated_device_id}
    return event


def send(
    messages: Iterable[Message],
    producer: EventHubProducerClient,
    speed: float,
    *,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Send all messages and return how many were sent.

    Like IoT Hub, this keeps the messages of one device in one partition and in
    order: the partition key is the authenticated device id, and each device has
    at most one open batch. There is no order between devices.

    Pacing follows sent_at: speed 1 is real time, 60 is sixty times faster, and
    0 sends as fast as possible without sleeping.
    """
    batches: dict[str, EventDataBatch] = {}
    buffered = 0
    sent = 0
    first_sent_at: datetime | None = None
    started = 0.0

    def flush() -> None:
        nonlocal buffered
        for batch in batches.values():
            producer.send_batch(batch)
        batches.clear()
        buffered = 0

    for message in messages:
        if speed > 0:
            if first_sent_at is None:
                first_sent_at, started = message.sent_at, clock()
            simulated = (message.sent_at - first_sent_at).total_seconds()
            due = started + simulated / speed
            if due > clock():
                flush()  # Everything buffered is due now, so do not hold it back.
                if (delay := due - clock()) > 0:
                    sleep(delay)

        _add(batches, message, producer)
        buffered += 1
        sent += 1
        if buffered >= MAX_BUFFERED_EVENTS:
            flush()

    flush()
    return sent


def _add(
    batches: dict[str, EventDataBatch],
    message: Message,
    producer: EventHubProducerClient,
) -> None:
    key = message.authenticated_device_id
    event = to_event(message)
    if key in batches:
        try:
            batches[key].add(event)
            return
        except ValueError:  # The batch is full.
            producer.send_batch(batches.pop(key))

    batch = producer.create_batch(partition_key=key)
    try:
        batch.add(event)
    except ValueError as exc:
        raise SenderError(f"a message from {key} is too large to send") from exc
    batches[key] = batch


def _speed(text: str) -> float:
    value = float(text)
    if not math.isfinite(value) or value < 0:
        raise argparse.ArgumentTypeError("must be 0 or higher")
    return value


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="telemetry_pipeline.sender",
        description="Send a simulator file to the local Event Hubs emulator.",
        allow_abbrev=False,
    )
    parser.add_argument("--input", metavar="FILE", required=True)
    parser.add_argument(
        "--speed",
        type=_speed,
        default=0.0,
        help="0 is as fast as possible, 1 is real time, 60 is sixty times faster "
        "(default: 0)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = _build_parser().parse_args(argv)
    try:
        with (
            open(args.input, encoding="utf-8") as file,
            EventHubProducerClient.from_connection_string(
                EMULATOR_CONNECTION_STRING, eventhub_name=EVENT_HUB
            ) as producer,
        ):
            sent = send(read_messages(file), producer, args.speed)
    except OSError as exc:
        sys.exit(f"cannot read {args.input}: {exc.strerror}")
    except (SenderError, EventHubError) as exc:
        sys.exit(f"sending failed: {exc}")
    print(f"sent {sent} messages")


if __name__ == "__main__":
    main()
