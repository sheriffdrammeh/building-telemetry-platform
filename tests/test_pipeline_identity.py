import pytest
from amqp_events import received_event

from telemetry_pipeline.identity import (
    IdentityError,
    IdentityMode,
    authenticated_device_id,
)
from telemetry_pipeline.settings import (
    EVENT_HUB_VARIABLE,
    STORAGE_VARIABLE,
    SettingsError,
    consumer_settings,
)

CLOUD = IdentityMode.CLOUD
EMULATOR = IdentityMode.EMULATOR


def test_test_events_look_like_received_events():
    event = received_event(trusted_id="sensor-0001", application_id="sensor-0002")

    key = b"iothub-connection-device-id"
    assert event.system_properties[key] == b"sensor-0001"
    assert event.properties == {key: b"sensor-0002"}


def test_cloud_mode_reads_the_trusted_metadata():
    event = received_event(trusted_id="sensor-0001")
    assert authenticated_device_id(event, CLOUD) == "sensor-0001"


def test_cloud_mode_ignores_a_spoofed_application_property():
    event = received_event(trusted_id="sensor-0001", application_id="sensor-0002")
    assert authenticated_device_id(event, CLOUD) == "sensor-0001"


def test_cloud_mode_never_falls_back_to_the_application_property():
    event = received_event(application_id="sensor-0002")
    with pytest.raises(IdentityError) as error:
        authenticated_device_id(event, CLOUD)
    assert "sensor-0002" not in str(error.value)


def test_emulator_mode_reads_the_application_property():
    event = received_event(application_id="sensor-0001")
    assert authenticated_device_id(event, EMULATOR) == "sensor-0001"


@pytest.mark.parametrize("mode", IdentityMode)
def test_missing_or_empty_identity_is_an_identity_error(mode):
    for event in (received_event(), received_event(trusted_id="", application_id="")):
        with pytest.raises(IdentityError):
            authenticated_device_id(event, mode)


@pytest.mark.parametrize("mode", IdentityMode)
def test_identity_with_a_nul_character_is_an_identity_error(mode):
    # PostgreSQL cannot store it, so it would otherwise stop the consumer.
    event = received_event(trusted_id="sensor\x00", application_id="sensor\x00")
    with pytest.raises(IdentityError):
        authenticated_device_id(event, mode)


def test_mode_is_required_and_must_be_known():
    event = received_event(trusted_id="sensor-0001", application_id="sensor-0001")
    with pytest.raises(TypeError):
        authenticated_device_id(event)
    with pytest.raises(ValueError, match="unknown identity mode"):
        authenticated_device_id(event, "auto")


# Connection settings


def test_cloud_mode_has_no_default_connection_strings():
    with pytest.raises(SettingsError) as error:
        consumer_settings(CLOUD, {})
    assert EVENT_HUB_VARIABLE in str(error.value)
    assert STORAGE_VARIABLE in str(error.value)


def test_cloud_settings_come_from_the_environment_and_stay_out_of_repr():
    environ = {
        EVENT_HUB_VARIABLE: "Endpoint=sb://example.servicebus.windows.net/;"
        "SharedAccessKeyName=reader;SharedAccessKey=top-secret;EntityPath=my-hub",
        STORAGE_VARIABLE: "AccountKey=top-secret",
    }
    settings = consumer_settings(CLOUD, environ)

    assert settings.namespace == "example.servicebus.windows.net"
    assert settings.event_hub == "my-hub"
    assert "top-secret" not in repr(settings)


def test_invalid_cloud_connection_string_is_not_quoted_in_the_error():
    environ = {EVENT_HUB_VARIABLE: "top-secret", STORAGE_VARIABLE: "x"}
    with pytest.raises(SettingsError) as error:
        consumer_settings(CLOUD, environ)
    assert "top-secret" not in str(error.value)
