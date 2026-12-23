"""JSONL output, one envelope per line.

The platform must never read injected_fault. Only payload and
authenticated_device_id may be sent to it.
"""

import json
from collections.abc import Iterable
from typing import TextIO

from telemetry_sim.sensor import format_timestamp
from telemetry_sim.simulator import Envelope


def to_json(envelope: Envelope) -> str:
    return json.dumps(
        {
            "authenticated_device_id": envelope.authenticated_device_id,
            "injected_fault": envelope.injected_fault,
            "payload": envelope.payload,
            "sent_at": format_timestamp(envelope.sent_at),
        },
        sort_keys=True,
        separators=(", ", ": "),
    )


def write_jsonl(envelopes: Iterable[Envelope], stream: TextIO) -> None:
    for envelope in envelopes:
        stream.write(to_json(envelope) + "\n")
