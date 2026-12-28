import pytest

from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import (
    AZURITE_CONNECTION_STRING,
    AZURITE_HOST_VARIABLE,
    EMULATOR_CONNECTION_STRING,
    EMULATOR_HOST_VARIABLE,
    EVENT_HUB_VARIABLE,
    STORAGE_VARIABLE,
    ConsumerSettings,
    SettingsError,
    consumer_settings,
)


def emulator(environ: dict[str, str]) -> ConsumerSettings:
    return consumer_settings(IdentityMode.EMULATOR, environ)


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


@pytest.mark.parametrize("variable", [EMULATOR_HOST_VARIABLE, AZURITE_HOST_VARIABLE])
@pytest.mark.parametrize(
    "host",
    [
        "",
        "myhub.servicebus.windows.net",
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
