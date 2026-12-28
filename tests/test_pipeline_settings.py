from pathlib import Path

import pytest

from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import (
    ALERTING_CONSUMER_GROUP,
    AZURITE_CONNECTION_STRING,
    AZURITE_HOST_VARIABLE,
    CONSUMER_GROUP,
    EMULATOR_CONNECTION_STRING,
    EMULATOR_HOST_VARIABLE,
    EVENT_HUB_VARIABLE,
    POSTGRES_HOST_VARIABLE,
    POSTGRES_PASSWORD_FILE_VARIABLE,
    STORAGE_VARIABLE,
    ConsumerSettings,
    DatabaseRole,
    DatabaseSettings,
    SettingsError,
    checkpoint_container,
    consumer_settings,
    database_settings,
)


def emulator(environ: dict[str, str]) -> ConsumerSettings:
    return consumer_settings(IdentityMode.EMULATOR, environ)


def database(environ: dict[str, str]) -> DatabaseSettings:
    return database_settings(IdentityMode.EMULATOR, DatabaseRole.CONSUMER, environ)


def test_emulator_defaults_are_unchanged():
    settings = emulator({})
    assert settings.namespace == "localhost"
    assert settings.event_hub_connection == EMULATOR_CONNECTION_STRING
    assert settings.storage_connection == AZURITE_CONNECTION_STRING
    assert "Endpoint=sb://localhost;" in EMULATOR_CONNECTION_STRING
    assert "BlobEndpoint=http://127.0.0.1:10000/" in AZURITE_CONNECTION_STRING


@pytest.mark.parametrize(
    "host", ["localhost", "eventhubs-emulator", "azurite", "a", "172.21.0.3"]
)
def test_custom_hosts_change_nothing_else(host):
    settings = emulator({EMULATOR_HOST_VARIABLE: host, AZURITE_HOST_VARIABLE: host})
    assert settings.namespace == host
    assert settings.event_hub_connection == EMULATOR_CONNECTION_STRING.replace(
        "localhost", host
    )
    assert settings.storage_connection == AZURITE_CONNECTION_STRING.replace(
        "127.0.0.1", host
    )


@pytest.mark.parametrize(
    "variable", [EMULATOR_HOST_VARIABLE, AZURITE_HOST_VARIABLE, POSTGRES_HOST_VARIABLE]
)
@pytest.mark.parametrize(
    "host",
    [
        "",
        "myhub.servicebus.windows.net",
        "mydb.postgres.database.azure.com",
        "localhost,mydb",
        "/var/run/postgresql",
        "localhost.",
        "sb://localhost",
        "localhost:5672",
        "localhost/path",
        "user@localhost",
        "localhost;EntityPath=other",
        "localhost\n",
        " localhost",
        "-localhost",
        "localhost-",
        "a" * 64,
        "EventHubs-Emulator",
        "172.21.0",
        "172.21.0.256",
        "2886008835",
        "0xac150003",
        "::1",
        "fe80::1%;EntityPath=other",
    ],
)
def test_invalid_hosts_are_rejected(variable, host):
    with pytest.raises(SettingsError, match=variable):
        emulator({variable: host})
        database({variable: host})


def test_emulator_mode_never_reads_the_cloud_connection_strings():
    class Environ(dict[str, str]):
        def get(self, key, default=None):
            assert key not in (EVENT_HUB_VARIABLE, STORAGE_VARIABLE)
            return super().get(key, default)

        def __getitem__(self, key):
            assert key not in (EVENT_HUB_VARIABLE, STORAGE_VARIABLE)
            return super().__getitem__(key)

    environ = Environ({EVENT_HUB_VARIABLE: "real", STORAGE_VARIABLE: "real"})
    assert emulator(environ) == emulator({})


# PostgreSQL


def test_database_defaults():
    assert database({}) == DatabaseSettings(
        host="127.0.0.1",
        user="telemetry_consumer",
        password_file=Path(".secrets/postgres/telemetry_consumer"),
    )


@pytest.mark.parametrize("host", ["localhost", "postgres", "172.21.0.3"])
def test_database_host_and_password_file(host):
    settings = database(
        {POSTGRES_HOST_VARIABLE: host, POSTGRES_PASSWORD_FILE_VARIABLE: "/run/password"}
    )
    assert settings.host == host
    assert settings.password_file == Path("/run/password")


@pytest.mark.parametrize("variable", ["PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE"])
def test_libpq_variables_that_change_the_host_are_refused(variable):
    with pytest.raises(SettingsError, match=variable):
        database({variable: "10.0.0.4"})


@pytest.mark.parametrize("role", DatabaseRole)
def test_no_role_can_connect_in_cloud_mode_yet(role):
    with pytest.raises(SettingsError, match="cloud mode is not supported yet"):
        database_settings(IdentityMode.CLOUD, role, {})


def test_each_consumer_has_its_own_group_and_checkpoints():
    storage = consumer_settings(IdentityMode.EMULATOR, {})
    alerting = consumer_settings(IdentityMode.EMULATOR, {}, ALERTING_CONSUMER_GROUP)
    assert storage.consumer_group == CONSUMER_GROUP == "processing"
    assert alerting.consumer_group == "alerting"
    names = [checkpoint_container(s.consumer_group) for s in (storage, alerting)]
    assert names == ["checkpoints-processing", "checkpoints-alerting"]
