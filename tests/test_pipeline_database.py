import psycopg
import pytest

from telemetry_pipeline import database
from telemetry_pipeline.database import connect, read_password
from telemetry_pipeline.settings import DatabaseSettings, SettingsError

SECRET = "top-secret-password"


@pytest.fixture
def settings(tmp_path) -> DatabaseSettings:
    path = tmp_path / "password"
    path.write_text(SECRET + "\n")
    return DatabaseSettings("127.0.0.1", "telemetry_consumer", path)


def test_password_comes_from_the_file_without_its_newline(settings):
    assert read_password(settings) == SECRET


def test_missing_or_empty_password_file_is_a_clear_error(settings):
    settings.password_file.write_text("\n")
    with pytest.raises(SettingsError, match="is empty"):
        read_password(settings)
    settings.password_file.unlink()
    with pytest.raises(SettingsError, match="cannot read the password file"):
        read_password(settings)


def test_password_never_appears_in_repr_or_errors(settings, monkeypatch):
    monkeypatch.setattr(database, "POSTGRES_PORT", 1)  # Nothing listens there.
    with pytest.raises(psycopg.OperationalError) as error:
        connect(settings)
    assert SECRET not in f"{error.value!s}{error.value!r}{settings!r}"


def test_every_step_has_a_time_limit(settings, monkeypatch):
    used = {}
    monkeypatch.setattr(psycopg, "connect", lambda **options: used.update(options))
    connect(settings)
    assert used["connect_timeout"] == 5
    assert "statement_timeout=10s" in used["options"]
    assert "idle_in_transaction_session_timeout=15s" in used["options"]
    assert used["keepalives_idle"] + 3 * used["keepalives_interval"] == 20
    assert used["tcp_user_timeout"] == 20_000


def test_a_rotated_password_is_read_at_the_next_connection(settings, monkeypatch):
    used = []
    monkeypatch.setattr(
        psycopg, "connect", lambda **options: used.append(options["password"])
    )
    connect(settings)
    settings.password_file.write_text("rotated")
    connect(settings)
    assert used == [SECRET, "rotated"]
