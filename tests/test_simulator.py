import json
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from statistics import mean
from typing import Any

import pytest

from telemetry_core.models import ValidMessage
from telemetry_core.validation import ReasonCode, Rejection, message_key, validate
from telemetry_sim.__main__ import main
from telemetry_sim.faults import MESSAGE_FAULTS, Count, Fault, Rate
from telemetry_sim.simulator import Envelope, RunResult, run

# None means that the message is valid.
EXPECTED_REASON = {
    Fault.NONE: None,
    Fault.REBOOT: None,
    Fault.DUPLICATE: None,
    Fault.OUT_OF_ORDER: None,
    Fault.DELAYED: None,
    Fault.OUT_OF_RANGE: ReasonCode.OUT_OF_RANGE,
    Fault.SPOOFED_IDENTITY: ReasonCode.IDENTITY_MISMATCH,
    Fault.CLOCK_AHEAD: ReasonCode.FUTURE_TIMESTAMP,
}

COUNTS = {
    Fault.REBOOT: Count(12),
    Fault.SILENT: Count(5),
    Fault.DUPLICATE: Count(40),
    Fault.OUT_OF_ORDER: Count(41),
    Fault.DELAYED: Count(42),
    Fault.OUT_OF_RANGE: Count(43),
    Fault.SPOOFED_IDENTITY: Count(44),
    Fault.CLOCK_AHEAD: Count(45),
}
RATES = {fault: Rate(0.1) for fault in COUNTS} | {
    Fault.REBOOT: Rate(0.02),
    Fault.SILENT: Rate(0.002),
}

CLI_ARGS = ["--sensors", "5", "--seed", "42", "--duration", "600"]


@pytest.fixture(scope="module")
def counted() -> RunResult:
    return run(sensors=20, seed=42, duration=3600, faults=COUNTS)


@pytest.fixture(scope="module", params=["counts", "rates", "one-second-interval"])
def faulty(request: pytest.FixtureRequest) -> RunResult:
    """Runs that contain every fault type."""
    if request.param == "counts":
        return request.getfixturevalue("counted")
    if request.param == "rates":
        return run(sensors=20, seed=7, duration=3600, faults=RATES)
    return run(sensors=20, seed=7, duration=360, interval=1, faults=RATES)


def check(envelope: Envelope) -> ValidMessage | Rejection:
    return validate(
        envelope.payload.encode(),
        envelope.authenticated_device_id,
        now=envelope.sent_at,
    )


def body(envelope: Envelope) -> dict[str, Any]:
    return json.loads(envelope.payload)


def measured_at(envelope: Envelope) -> datetime:
    return datetime.fromisoformat(body(envelope)["measured_at"])


def boot(envelope: Envelope) -> tuple[str, str]:
    # The authenticated id, because a spoofed payload names another sensor.
    return envelope.authenticated_device_id, body(envelope)["boot_id"]


def with_fault(result: RunResult, fault: Fault) -> list[Envelope]:
    return [line for line in result.lines if line.injected_fault is fault]


# Determinism and output


def cli_output(capsys: pytest.CaptureFixture[str], *args: str) -> str:
    main([*CLI_ARGS, *args])
    return capsys.readouterr().out


def test_same_seed_gives_identical_output(capsys):
    faults = ["--fault", "duplicate=0.1", "--fault", "reboot=3x", "--fault", "silent=1x"]
    first = cli_output(capsys, *faults)

    assert first
    assert cli_output(capsys, *faults) == first
    assert cli_output(capsys, *faults, "--seed", "43") != first


def test_order_of_fault_arguments_does_not_matter(capsys):
    one = cli_output(capsys, "--fault", "delayed=3x", "--fault", "duplicate=4x")
    other = cli_output(capsys, "--fault", "duplicate=4x", "--fault", "delayed=3x")
    assert one == other


def test_output_format(capsys):
    line = cli_output(capsys).splitlines()[0]
    envelope = json.loads(line)

    assert list(envelope) == [
        "authenticated_device_id",
        "injected_fault",
        "payload",
        "sent_at",
    ]
    assert envelope["authenticated_device_id"] == "sensor-0001"
    assert envelope["injected_fault"] == "none"
    assert envelope["sent_at"] == "2026-12-22T08:00:00Z"
    assert list(json.loads(envelope["payload"])) == [
        "schema_version",
        "device_id",
        "boot_id",
        "sequence_number",
        "measured_at",
        "measurements",
    ]


def test_output_file_is_identical_to_stdout(capsys, tmp_path):
    path = tmp_path / "messages.jsonl"
    main([*CLI_ARGS, "--output", str(path)])
    assert capsys.readouterr().out == ""
    assert path.read_bytes() == cli_output(capsys).encode()


# Independent random streams


def test_sensor_data_does_not_depend_on_the_number_of_sensors():
    small = run(sensors=3, seed=42, duration=3600)
    large = run(sensors=10, seed=42, duration=3600)

    def first_sensor(result: RunResult) -> list[Envelope]:
        return [
            line
            for line in result.lines
            if line.authenticated_device_id == "sensor-0001"
        ]

    assert len(first_sensor(small)) == 360
    assert first_sensor(small) == first_sensor(large)


def test_message_faults_do_not_change_the_underlying_data():
    faults = {fault: Rate(0.1) for fault in MESSAGE_FAULTS}
    clean = run(sensors=10, seed=42, duration=3600)
    faulty = run(sensors=10, seed=42, duration=3600, faults=faults)

    clean_payloads = {
        (*boot(line), body(line)["sequence_number"]): line.payload
        for line in clean.lines
    }
    modified = {Fault.OUT_OF_RANGE, Fault.SPOOFED_IDENTITY, Fault.CLOCK_AHEAD}
    compared = set()
    for line in faulty.lines:
        if line.injected_fault not in modified:
            key = (*boot(line), body(line)["sequence_number"])
            assert line.payload == clean_payloads[key]
            compared.add(line.injected_fault)

    assert compared == {
        Fault.NONE,
        Fault.DUPLICATE,
        Fault.OUT_OF_ORDER,
        Fault.DELAYED,
    }


def test_reboot_only_changes_boot_id_and_sequence_number():
    clean = run(sensors=10, seed=42, duration=3600)
    rebooted = run(sensors=10, seed=42, duration=3600, faults={Fault.REBOOT: Count(5)})
    reboots = with_fault(rebooted, Fault.REBOOT)
    rebooted_ids = {line.authenticated_device_id for line in reboots}
    assert len(reboots) == 5

    # Without message faults, both runs have one line per sensor and tick, in the
    # same order.
    for before, after in zip(clean.lines, rebooted.lines, strict=True):
        assert before.authenticated_device_id == after.authenticated_device_id
        assert measured_at(before) == measured_at(after)
        assert body(before)["measurements"] == body(after)["measurements"]
        if after.authenticated_device_id not in rebooted_ids:
            assert before.payload == after.payload


# Agreement with pass 1 validation


def test_every_line_gets_the_expected_validation_result(faulty):
    assert {line.injected_fault for line in faulty.lines} == set(EXPECTED_REASON)
    for line in faulty.lines:
        result = check(line)
        reason = result.reason if isinstance(result, Rejection) else None
        assert reason == EXPECTED_REASON[line.injected_fault], (line, result)


def test_counts_are_exact(counted):
    actual = Counter(line.injected_fault for line in counted.lines)
    del actual[Fault.NONE]

    expected = {fault: count.value for fault, count in COUNTS.items()}
    assert len(counted.silence_events) == expected.pop(Fault.SILENT)
    assert actual == expected


def test_rate_is_respected():
    result = run(sensors=100, seed=1, duration=3600, faults={Fault.DELAYED: Rate(0.05)})
    assert len(with_fault(result, Fault.DELAYED)) / 36_000 == pytest.approx(0.05, abs=0.01)


# Order and time


def test_lines_are_ordered(faulty):
    keys = [(line.sent_at, line.authenticated_device_id) for line in faulty.lines]
    assert keys == sorted(keys)


def test_only_clock_ahead_is_sent_before_it_was_measured(faulty):
    for line in faulty.lines:
        difference = line.sent_at - measured_at(line)
        match line.injected_fault:
            case Fault.CLOCK_AHEAD:
                assert timedelta(minutes=6) <= -difference <= timedelta(minutes=60)
            case Fault.DELAYED:
                assert timedelta(minutes=1) <= difference <= timedelta(minutes=15)
            case Fault.DUPLICATE | Fault.OUT_OF_ORDER:
                assert difference > timedelta(0)
            case _:
                assert difference == timedelta(0)


def test_out_of_order_message_is_overtaken(faulty):
    highest: dict[tuple[str, str], int] = defaultdict(int)
    for line in faulty.lines:
        sequence_number = body(line)["sequence_number"]
        if line.injected_fault is Fault.OUT_OF_ORDER:
            assert highest[boot(line)] > sequence_number
        highest[boot(line)] = max(highest[boot(line)], sequence_number)


# Duplicates, reboots and sequence numbers


def test_duplicate_repeats_an_earlier_message(faulty):
    originals: dict[tuple[str, str], Envelope] = {}
    for line in faulty.lines:
        key = (line.authenticated_device_id, line.payload)
        if line.injected_fault is Fault.DUPLICATE:
            original = originals[key]
            assert original.injected_fault is Fault.NONE
            assert line.sent_at > original.sent_at
            assert message_key(check(line)) == message_key(check(original))
        else:
            originals[key] = line


def test_message_key_is_unique_except_for_duplicates(faulty):
    keys = [
        (*boot(line), body(line)["sequence_number"])
        for line in faulty.lines
        if line.injected_fault is not Fault.DUPLICATE
    ]
    assert len(keys) == len(set(keys))


def test_sequence_numbers_are_continuous_within_each_boot(faulty):
    sequences: dict[tuple[str, str], list[int]] = defaultdict(list)
    for line in faulty.lines:
        if line.injected_fault is not Fault.DUPLICATE:
            sequences[boot(line)].append(body(line)["sequence_number"])

    for numbers in sequences.values():
        assert sorted(numbers) == list(range(1, len(numbers) + 1))


def test_reboot_starts_a_new_boot(faulty):
    reboots = with_fault(faulty, Fault.REBOOT)
    assert all(body(line)["sequence_number"] == 1 for line in reboots)

    # Every sensor has its initial boot, plus one new boot per reboot. A reboot
    # line that kept the old boot_id would make this number too low.
    boots = {boot(line) for line in faulty.lines}
    assert len({boot(line) for line in reboots}) == len(reboots)
    assert len(boots) == 20 + len(reboots)


# Silence


def test_silent_sensor_stops_sending(faulty):
    assert faulty.silence_events
    last_measured: dict[str, datetime] = {}
    for line in faulty.lines:
        # The measured_at of a clock_ahead message is wrong on purpose. It is
        # sent at the moment it was really measured.
        ahead = line.injected_fault is Fault.CLOCK_AHEAD
        real_time = line.sent_at if ahead else measured_at(line)
        device_id = line.authenticated_device_id
        last_measured[device_id] = max(last_measured.get(device_id, real_time), real_time)

    for device_id, silent_from in faulty.silence_events.items():
        assert last_measured[device_id] < silent_from


# Normal generation


def test_clean_run_has_360_valid_lines_per_sensor():
    result = run(sensors=10, seed=42, duration=3600)

    counts = Counter(line.authenticated_device_id for line in result.lines)
    assert counts == {f"sensor-{number:04d}": 360 for number in range(1, 11)}
    assert result.silence_events == {}
    assert all(line.injected_fault is Fault.NONE for line in result.lines)
    assert all(isinstance(check(line), ValidMessage) for line in result.lines)


def test_duration_that_is_not_a_multiple_of_the_interval():
    result = run(sensors=1, seed=1, duration=25)
    assert [body(line)["measured_at"][-3:] for line in result.lines] == ["00Z", "10Z", "20Z"]


def test_measurements_stay_believable_over_a_long_run():
    days = 28
    result = run(sensors=5, seed=3, duration=days * 86_400, interval=300)

    by_hour: dict[int, list[float]] = defaultdict(list)
    for line in result.lines:
        message = check(line)
        assert isinstance(message, ValidMessage), message
        assert 10 < message.measurements.temperature < 35
        assert 20 < message.measurements.humidity < 65
        assert 400 < message.measurements.co2 < 1500
        by_hour[message.measured_at.hour].append(message.measurements.co2)

    # CO2 builds up during office hours and is back near 420 ppm at night.
    assert mean(by_hour[14]) > mean(by_hour[4]) + 100
    assert mean(by_hour[4]) < 500


def test_a_thousand_sensors_for_an_hour():
    started = time.perf_counter()
    result = run(sensors=1000, seed=42, duration=3600)
    elapsed = time.perf_counter() - started

    assert len(result.lines) == 360_000
    assert result.lines[-1].authenticated_device_id == "sensor-1000"
    assert elapsed < 15  # Normally a few seconds. The margin is for slow machines.


# CLI errors


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--fault", "duplicate=0.01", "--fault", "duplicate=5x"], "configured twice"),
        (["--fault", "duplicate=1"], "invalid amount"),
        (["--fault", "duplicate=1.5"], "between 0 and 1"),
        (["--fault", "duplicate"], "invalid amount"),
        (["--fault", "explode=5x"], "unknown fault type"),
        (["--fault", "none=5x"], "unknown fault type"),
        (["--fault", "delayed=0.6", "--fault", "duplicate=0.6"], "more than 1"),
        (["--fault", "delayed=301x"], "only has room for 300"),
        (["--fault", "silent=6x"], "only has room for 5"),
        (["--fault", "spoofed_identity=1x", "--sensors", "1"], "at least 2 sensors"),
        (["--sensors", "0"], "between 1 and 1000"),
        (["--sensors", "1001"], "between 1 and 1000"),
        (["--seed", "-1"], "must not be negative"),
        (["--duration", "0"], "at least 1 second"),
        (["--interval", "0"], "at least 1 second"),
        (["--start", "yesterday"], "invalid timestamp"),
        (["--start", "2026-12-22T08:00:00"], "explicit timezone"),
        (["--start", "9999-12-31T23:59:59Z"], "supported dates"),
    ],
    ids=lambda value: " ".join(value) if isinstance(value, list) else "",
)
def test_invalid_arguments(capsys, args: list[str], message: str):
    with pytest.raises(SystemExit) as error:
        main([*CLI_ARGS, *args])

    assert error.value.code == 2
    assert message in capsys.readouterr().err
