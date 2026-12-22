# ADR 001: Message format and idempotency

## Context

Building sensors send measurements to the platform through IoT Hub. Messages can arrive late or more than once, so consumers need a reliable way to recognize a message they have already handled.

Each device numbers its messages with a `sequence_number`, but the counter restarts at 1 after every reboot. The payload also contains a `device_id`, which is only a claim made by the sender. IoT Hub separately provides the identity that the device authenticated with.

## Options

**Idempotency key**

1. `(device_id, sequence_number)`: simple, but a reboot reuses old sequence numbers, so new measurements would be discarded as duplicates.
2. `(device_id, sequence_number)` with a counter that survives reboots: unique, but every device must write the counter to persistent storage reliably.
3. A separate `event_id` UUID per message: unique, but it adds a second identifier and says nothing about message order or gaps.
4. `(device_id, boot_id, sequence_number)`: unique across reboots without a persistent counter, and gaps within one boot remain visible.

**Device identity**

1. Trust the payload's `device_id`.
2. Silently replace it with the authenticated identity.
3. Compare the two and reject the message if they differ.

**Platform timestamps**

1. Include `enqueued_at` and `processed_at` in the device message.
2. Keep them outside the payload, as metadata added by the platform.

## Decision

- **The idempotency key is `(device_id, boot_id, sequence_number)`.** The device generates a new `boot_id` UUID on every boot, which separates sequence numbers that would otherwise repeat.
- **There is no `event_id`.** The key already identifies a message uniquely. Following a message through the services is a tracing concern, which OpenTelemetry trace ids will handle.
- **The authenticated identity is authoritative.** A device could send another device's id by mistake or on purpose. A mismatch is rejected as `identity_mismatch` instead of being corrected, because it points to a misconfigured or compromised device.
- **Platform timestamps are not part of the payload.** The device cannot know when a message is enqueued or processed. It sends only `measured_at`, and v1 rejects unknown fields, including `enqueued_at` and `processed_at`.
- **`message_key` is the stable message identity used for idempotency.** The OpenTelemetry `trace_id` is for distributed tracing. It is not a replacement for `message_key` and does not necessarily stay the same across redeliveries.
- **Identity is checked before data-quality validation.** An identity mismatch is a security signal and must not be hidden by malformed measurements or timestamps.
- **Duplicate JSON keys are rejected.** Parsers disagree on which value wins, so one payload could be read as two different messages.
- **`sequence_number` is capped at 2^63 - 1.** Every valid message can then be stored in a signed 64-bit column.

## Consequences

- A device must resend a message with its original `boot_id` and `sequence_number`. Changing either one makes the retry a new message.
- Validation computes the key but does not remove duplicates. Consumers that store data must enforce uniqueness on it.
- Sequence numbers give an order within one boot only. A random `boot_id` does not show which boot came first.
- Old messages are accepted because delayed data is still valid. Messages more than 5 minutes in the future are rejected, so a device with a fast clock loses data until its clock is corrected.
- Adding a field requires a new `schema_version`, and consumers must support it before devices start sending it.
