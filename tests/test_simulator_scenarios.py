import json
from datetime import datetime, timedelta
from typing import Any

import pytest

from telemetry_sim.__main__ import main
from telemetry_sim.faults import Count, Fault, Rate
from telemetry_sim.scenarios import Scenario
from telemetry_sim.simulator import RunResult, run

ARGS: dict[str, Any] = {"sensors": 10, "seed": 42, "duration": 7200}
FAULTS = {
    Fault.REBOOT: Count(5),
    Fault.DUPLICATE: Rate(0.05),
    Fault.OUT_OF_ORDER: Rate(0.05),
    Fault.DELAYED: Rate(0.05),
}


def episodes(result: RunResult, scenario: Scenario) -> dict[str, tuple[datetime, datetime]]:
    return {
        item.device_id: (item.start, item.end)
        for item in result.episodes
        if item.scenario is scenario
    }


@pytest.mark.parametrize("faults", [{}, FAULTS])
def test_offline_only_removes_lines_and_ends(faults):
    normal = run(**ARGS, faults=faults)
    result = run(**ARGS, faults=faults, scenarios={Scenario.OFFLINE: 3})
    offline = episodes(result, Scenario.OFFLINE)
    assert len(offline) == 3

    remaining = iter(normal.lines)
    assert all(line in remaining for line in result.lines)  # The same lines, in order.
    removed = [line for line in normal.lines if line not in set(result.lines)]
    assert {line.authenticated_device_id for line in removed} == set(offline)

    for device_id, (start, end) in offline.items():
        sent = [x.sent_at for x in result.lines if x.authenticated_device_id == device_id]
        assert start in sent and end in sent
        assert not any(start < time < end for time in sent)
        # Delayed messages can take up to 15 minutes from it.
        shortest = timedelta(minutes=30 if faults else 45)
        assert shortest <= end - start <= timedelta(minutes=61)


def test_high_co2_only_changes_co2_of_its_sensors():
    normal = run(**ARGS)
    result = run(**ARGS, scenarios={Scenario.HIGH_CO2: 3})
    high = episodes(result, Scenario.HIGH_CO2)
    assert len(high) == 3
    for before, after in zip(normal.lines, result.lines, strict=True):
        old, new = json.loads(before.payload), json.loads(after.payload)
        co2 = new["measurements"].pop("co2")
        unchanged = old["measurements"].pop("co2") == co2
        assert old == new
        start, end = high.get(after.authenticated_device_id, (None, None))
        if start is None or end is None:
            assert unchanged
        elif start <= after.sent_at <= end:
            assert co2 > 1100
        elif end < after.sent_at <= end + timedelta(minutes=15):
            assert co2 < 750
    for start, end in high.values():
        assert timedelta(minutes=19) <= end - start <= timedelta(minutes=40)


def test_scenarios_have_their_own_random_streams():
    both = run(**ARGS, scenarios={Scenario.OFFLINE: 1, Scenario.HIGH_CO2: 1})
    offline = run(**ARGS, faults=FAULTS, scenarios={Scenario.OFFLINE: 1})
    assert set(episodes(both, Scenario.OFFLINE)) == set(episodes(offline, Scenario.OFFLINE))
    # One sensor never has both.
    many = run(**ARGS, scenarios={Scenario.OFFLINE: 5, Scenario.HIGH_CO2: 5})
    assert len({item.device_id for item in many.episodes}) == 10


def test_a_sensor_that_is_silent_for_good_gets_no_episode():
    result = run(
        **ARGS, faults={Fault.SILENT: Count(7)}, scenarios={Scenario.OFFLINE: 3}
    )
    assert not result.silence_events.keys() & episodes(result, Scenario.OFFLINE).keys()


def test_answer_key_is_a_separate_file(tmp_path, capsys):
    key = tmp_path / "key.jsonl"
    main(
        "--sensors 5 --seed 1 --duration 7200 --scenario offline=1x "
        f"--scenario co2_high=1x --answer-key {key}".split()
    )
    lines = [json.loads(line) for line in key.read_text().splitlines()]
    assert [line["alert_type"] for line in lines] == ["offline", "co2_high"]
    assert list(lines[0]) == ["device_id", "alert_type", "start", "end"]
    output = capsys.readouterr().out
    assert "alert_type" not in output and "scenario" not in output


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ("--scenario offline=0.1", "invalid amount"),
        ("--scenario silent=1x", "unknown scenario"),
        ("--scenario offline=1x --scenario offline=2x", "configured twice"),
        ("--scenario offline=6x", "only 5 sensors are left"),
        ("--scenario offline=3x --scenario co2_high=3x", "only 2 sensors are left"),
        ("--scenario offline=1x --duration 4000", "at least 4210 seconds"),
    ],
)
def test_invalid_scenarios(options, message, capsys):
    with pytest.raises(SystemExit):
        main(f"--sensors 5 --seed 1 --duration 7200 {options}".split())
    assert message in capsys.readouterr().err
