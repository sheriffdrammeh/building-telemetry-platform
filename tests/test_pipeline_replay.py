"""The rules of replay. See test_replay_integration.py for its effects."""

import pytest

from telemetry_core.validation import ReasonCode
from telemetry_pipeline import replay
from telemetry_pipeline.consumer import IDENTITY_ERROR
from telemetry_pipeline.storage import MESSAGE_KEY_CONFLICT


def test_every_reason_code_has_exactly_one_rule():
    # A new code must not become replayable, or be forgotten, by accident.
    rules = [*replay.REPLAYABLE, replay.ONLY_WITH_FLAG, *replay.NEVER]
    assert sorted(rules) == sorted([*ReasonCode, IDENTITY_ERROR, MESSAGE_KEY_CONFLICT])


@pytest.mark.parametrize(
    ("options", "message"),
    [
        (["--reason", "payload_too_large"], "the payload was not stored"),
        (["--reason", "identity_error"], "no authenticated identity"),
        (["--reason", "message_key_conflict"], "the stored row still wins"),
        (["--reason", "identity_mismatch"], "requires --include-identity-mismatch"),
        (["--reason", "unknown"], "invalid choice"),
    ],
)
def test_reasons_that_cannot_be_replayed_are_refused(options, message, capsys):
    with pytest.raises(SystemExit):
        replay.main(["--mode", "emulator", *options])
    assert message in capsys.readouterr().err


def test_cloud_mode_is_not_supported_yet():
    with pytest.raises(SystemExit, match="cloud mode is not supported yet"):
        replay.main(["--mode", "cloud"])
