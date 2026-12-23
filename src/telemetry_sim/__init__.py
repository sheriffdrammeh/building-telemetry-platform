"""Deterministic device simulator: a test tool for the telemetry pipeline.

Every output line is an envelope that mirrors what IoT Hub delivers: the device
message as a string, plus the identity the device authenticated with.

injected_fault and sent_at are simulator metadata, for tests only. Only payload
and authenticated_device_id may be sent to the platform. The platform must never
read injected_fault: it would be told the answer it is supposed to work out.
"""
