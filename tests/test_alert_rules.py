import random
import uuid
from datetime import datetime, timedelta

import pytest
from alert_events import Partition, apply, at, names

from telemetry_core.validation import validate
from telemetry_pipeline import alert_rules, alerting, offline
from telemetry_pipeline.alert_rules import (
    CO2_HIGH,
    DECOMMISSIONED,
    OFFLINE,
    RECOVERED,
    open_offline,
)
from telemetry_pipeline.storage import Received, Source
from telemetry_sim.faults import MESSAGE_FAULTS, Fault, Rate
from telemetry_sim.simulator import run

OPENED = (CO2_HIGH, 1, "opened")
CLOSED = (CO2_HIGH, 1, "closed")


@pytest.fixture
def partition() -> Partition:
    return Partition()


def test_production_values():
    """The end-to-end tests shorten some of these, but only in their own processes."""
    assert alert_rules.CO2_OPEN_ABOVE == 1000
    assert alert_rules.CO2_CLOSE_BELOW == 800
    assert alert_rules.CO2_HOLD == timedelta(minutes=10)
    assert alert_rules.MAX_SAMPLE_GAP == timedelta(minutes=2)
    assert alert_rules.MAX_LATENESS == timedelta(minutes=15)
    assert alert_rules.OFFLINE_AFTER == timedelta(minutes=20)
    assert alert_rules.MAX_INTERRUPTION == timedelta(minutes=3)
    assert offline.QUESTION_SECONDS == 30
    assert offline.QUESTION_TIMEOUT_SECONDS == 5
    assert alerting.PROGRAM.prefetch == 50
    # A late message, one interval and an interruption never add up to an alert.
    longest = alert_rules.MAX_LATENESS + timedelta(seconds=10) + alert_rules.MAX_INTERRUPTION
    assert longest < alert_rules.OFFLINE_AFTER


# CO2


def test_sustained_high_opens_once_and_recovery_closes(partition):
    state, [opened] = apply(partition.series(0, 3000, 1001))
    assert names([opened]) == [OPENED]
    assert (opened.condition_since, opened.triggered_at) == (at(0), at(600))
    assert (opened.co2, opened.measured_at, opened.close_reason) == (1001, at(600), None)

    state, [closed] = apply(partition.series(3010, 5000, 799), state)
    assert names([closed]) == [CLOSED]
    assert (closed.condition_since, closed.triggered_at) == (at(3010), at(3610))
    assert closed.close_reason == RECOVERED

    _, transitions = apply(partition.series(5010, 6000, 1500), state)
    assert names(transitions) == [(CO2_HIGH, 2, "opened")]


@pytest.mark.parametrize(("co2", "seconds"), [(1000, 7200), (1001, 590)])
def test_not_high_or_not_long_enough(partition, co2, seconds):
    assert apply(partition.series(0, seconds, co2))[1] == []


def test_values_around_the_limit_do_not_flap(partition):
    rng = random.Random(1)
    noise = [partition.event(s, 1000 + rng.uniform(-60, 60)) for s in range(0, 7200, 10)]
    state, transitions = apply(noise)
    assert transitions == []

    # Once open, the same noise does not close it, and neither does the closing level.
    state, transitions = apply(partition.series(7200, 7800, 1200), state)
    assert names(transitions) == [OPENED]
    noise = [partition.event(s, 1000 + rng.uniform(-60, 60)) for s in range(7810, 15000, 10)]
    state, transitions = apply([*noise, *partition.series(15000, 17000, 800)], state)
    assert transitions == []


def test_one_normal_value_restarts_the_count(partition):
    events = [*partition.series(0, 590, 1500), partition.event(600, 1000)]
    state, transitions = apply([*events, *partition.series(610, 1200, 1500)])
    assert transitions == []
    assert names(apply([partition.event(1210, 1500)], state)[1]) == [OPENED]


@pytest.mark.parametrize(("gap", "opens"), [(120, True), (121, False)])
def test_gap_restarts_the_count(partition, gap, opens):
    events = [*partition.series(0, 300, 1500), *partition.series(300 + gap, 700, 1500)]
    assert bool(apply(events)[1]) is opens


def test_silence_never_closes_a_co2_alert(partition):
    state, _ = apply(partition.series(0, 600, 1500))
    state, transitions = apply(
        [partition.event(4000, 500), partition.event(8000, 500)], state
    )
    assert transitions == []
    assert state.co2_open


# Late messages


def test_late_message_changes_no_co2_decision(partition):
    # A low value that arrives late does not interrupt the count, and high ones that
    # arrive late do not start one. A duplicate is late as well.
    events = partition.series(0, 590, 1500)
    late = events.pop(30)
    low = partition.event(300, 500, enqueued=595)
    state, transitions = apply([*events, low, late, events[-1]])
    assert transitions == []
    before = (state.co2_run_since, state.measured_at, state.sequence_number)
    assert before == (at(0), at(590), 60)
    assert names(apply([partition.event(600, 1500)], state)[1]) == [OPENED]

    other = Partition()
    state, _ = apply([other.event(3000, 600)])
    backlog = [other.event(s, 1500, enqueued=3001) for s in range(0, 2000, 10)]
    assert apply(backlog, state)[1] == []


def test_backlog_sent_in_order_is_evaluated(partition):
    # The connection was down for 15 minutes, and then everything arrives at once.
    state, _ = apply([partition.event(0, 1500)])
    backlog = [partition.event(s, 1500, enqueued=900) for s in range(10, 901, 10)]
    _, [opened] = apply(backlog, state)
    assert (opened.measured_at, opened.triggered_at) == (at(600), at(900))


# Reboots


def test_reboot_keeps_the_alert_and_the_count(partition):
    second, third = uuid.uuid4(), uuid.uuid4()
    first = partition.series(0, 300, 1500)
    rebooted = [
        partition.event(s, 1500, boot=second, number=s // 10 - 32)
        for s in range(330, 601, 10)
    ]
    state, transitions = apply([*first, *rebooted])
    assert names(transitions) == [OPENED]
    state, transitions = apply([partition.event(630, 1500, boot=third, number=1)], state)
    assert transitions == []
    assert state.co2_open


def test_wrong_clock_after_a_reboot_restarts_the_count(partition):
    # The clock starts in the past, and the durations are right again from there.
    boot = uuid.uuid4()
    events = [
        partition.event(s - 1e8, 1500, enqueued=s, boot=boot, number=s)
        for s in range(310, 911, 10)
    ]
    state, transitions = apply([*partition.series(0, 300, 1500), *events[:-1]])
    assert transitions == []
    assert names(apply(events[-1:], state)[1]) == [OPENED]


def test_late_message_from_an_earlier_boot(partition):
    boot = uuid.uuid4()
    first = partition.series(0, 300, 1500)
    second = [partition.event(s, 1500, boot=boot, number=s) for s in range(310, 600, 10)]
    # Its number is higher than all others from that boot, and it is still late.
    late = partition.event(305, 500, enqueued=595, number=99)
    state, _ = apply([*first, *second])
    count = state.co2_run_since
    state, transitions = apply([late], state)
    assert transitions == []
    assert (state.co2_run_since, state.boot_id) == (count, boot)
    assert state.last_seen_at == at(595)  # But it is a sign of life.


def test_wrongly_ordered_boot_recovers_after_15_minutes(partition):
    running, unseen = uuid.uuid4(), uuid.uuid4()
    state, _ = apply([partition.event(0), partition.event(10, boot=running, number=1)])
    # A short boot between those two, of which every message was late.
    state, _ = apply([partition.event(5, enqueued=20, boot=unseen, number=1)], state)
    assert state.boot_id == unseen
    state, _ = apply([partition.event(920, boot=running, number=92)], state)
    assert state.boot_id == unseen
    state, _ = apply([partition.event(930, boot=running, number=93)], state)
    assert state.boot_id == running


def test_invented_boots_do_not_grow_the_row_without_limit(partition):
    events = [partition.event(1, boot=uuid.uuid4(), number=1) for _ in range(500)]
    assert len(apply(events)[0].superseded_boots) == 100


# Offline


def test_every_authenticated_event_is_a_sign_of_life(partition):
    assert alert_rules.apply_event(None, partition.event(0, rejected=True)) == (None, [])
    state, _ = apply([partition.event(0), partition.event(50, rejected=True)])
    assert state.last_seen_at == at(50)

    opened = open_offline(state, at(0))
    assert (opened.condition_since, opened.triggered_at) == (at(50), at(1250))
    _, [closed] = apply([partition.event(2000, rejected=True)], state)
    assert names([closed]) == [(OFFLINE, 1, "closed")]
    assert closed.close_reason == RECOVERED


def test_decommissioned_device_is_not_monitored(partition):
    state, _ = apply(partition.series(0, 600, 1500))
    open_offline(state, at(0))
    transitions = alert_rules.decommission(state, at(5000))
    assert names(transitions) == [(OFFLINE, 1, "closed"), CLOSED]
    assert {item.close_reason for item in transitions} == {DECOMMISSIONED}

    state, transitions = apply([partition.event(5010, rejected=True)], state)
    assert not state.monitored and transitions == []
    state, transitions = apply([partition.event(5020)], state)
    assert state.monitored and transitions == []


# Comparison with an independent implementation


def reference(samples: list[tuple[datetime, float]]) -> list[tuple[str, datetime]]:
    """Look back over the last 10 minutes from every sample. Slow, but simple."""
    result: list[tuple[str, datetime]] = []
    since = 0  # Samples before the last transition do not count.
    for index, (now, _) in enumerate(samples):
        is_open = bool(result) and result[-1][0] == "opened"
        first = index
        while first >= since and (
            samples[first][1] < 800 if is_open else samples[first][1] > 1000
        ):
            if now - samples[first][0] >= timedelta(minutes=10):
                result.append(("closed" if is_open else "opened", now))
                since = index + 1
                break
            first -= 1
            if first >= 0 and samples[first + 1][0] - samples[first][0] > timedelta(minutes=2):
                break
    return result


@pytest.mark.parametrize("faulty", [False, True])
def test_rules_match_a_simple_reference_on_natural_data(faulty):
    faults = {fault: Rate(0.05) for fault in MESSAGE_FAULTS} | {Fault.REBOOT: Rate(0.002)}
    result = run(sensors=40, seed=42, duration=6 * 3600, faults=faults if faulty else {})
    by_device: dict[str, list[Received]] = {}
    for number, line in enumerate(result.lines):
        device_id = line.authenticated_device_id
        verdict = validate(line.payload.encode(), device_id, line.sent_at)
        source = Source("localhost", "test", "0", None, number, line.sent_at)
        by_device.setdefault(device_id, []).append(Received(source, b"", device_id, verdict))

    total = 0
    for events in by_device.values():
        # In order: newer than everything before it. The simulator's clocks are right, so
        # measured_at shows that here, also across reboots.
        samples: list[tuple[datetime, float]] = []
        for event in events:
            message = event.verdict
            if hasattr(message, "measured_at"):
                newest = samples[-1][0] if samples else None
                if newest is None or message.measured_at > newest:
                    samples.append((message.measured_at, message.measurements.co2))
        _, transitions = apply(events)
        found = [(item.transition, item.measured_at) for item in transitions]
        assert found == reference(samples)
        total += len(found)
    assert total > 40
