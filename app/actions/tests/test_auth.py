"""Tests for the iTrack settings models and the Authentication action (the portal's connection test)."""
import uuid
from types import SimpleNamespace

import httpx
import pydantic
import pytest
import respx

from app.actions import handlers
from app.actions.configurations import AuthenticateConfig, PullObservationsConfig
from app.actions.tests.fake_navixy import BASE_URL, HOST, LOGIN, PASSWORD, FakeNavixy, navixy_error
from app.services.errors import (
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationRateLimitError,
)

AUTH = {"login": LOGIN, "password": PASSWORD}


def make_integration(endpoint=BASE_URL, auth_data=AUTH):
    """A connection whose Authentication settings hold `endpoint` as the Connection URL (None: not saved)."""
    configurations = []
    if auth_data is not None:
        data = dict(auth_data)
        if endpoint is not None and "endpoint" not in data:
            data["endpoint"] = endpoint
        configurations.append(SimpleNamespace(action=SimpleNamespace(value="auth"), data=data))
    return SimpleNamespace(id=uuid.uuid4(), base_url="https://ignored.example.test/", configurations=configurations)


# Settings models

def test_the_password_is_a_masked_secret():
    config = AuthenticateConfig.parse_obj(AUTH)
    assert isinstance(config.password, pydantic.SecretStr)
    assert PASSWORD not in repr(config) and PASSWORD not in str(config.dict())
    assert AuthenticateConfig.schema()["properties"]["password"]["format"] == "password"


@pytest.mark.parametrize("data", [{"login": LOGIN, "password": ""}, {"login": " \n", "password": PASSWORD},
                                  {"login": LOGIN}, {"password": PASSWORD}])
def test_a_blank_or_missing_login_or_password_is_invalid(data):
    with pytest.raises(pydantic.ValidationError):
        AuthenticateConfig.parse_obj(data)


def test_a_login_pasted_with_spaces_is_trimmed_and_the_password_is_kept_as_typed():
    config = AuthenticateConfig.parse_obj({"login": f" {LOGIN}\n", "password": f" {PASSWORD} "})
    assert config.login == LOGIN and config.password.get_secret_value() == f" {PASSWORD} "


@pytest.mark.parametrize("data", [AUTH, {**AUTH, "endpoint": None}, {**AUTH, "endpoint": ""},
                                  {**AUTH, "endpoint": "   "}])
def test_the_connection_url_defaults_to_the_itrack_api_over_https(data):
    assert AuthenticateConfig.parse_obj(data).endpoint == "https://api.itrack.live"


def test_the_connection_url_comes_first_in_the_portal_form_with_its_default():
    schema = AuthenticateConfig.schema()
    assert schema["properties"]["endpoint"]["default"] == "https://api.itrack.live"
    assert AuthenticateConfig.ui_schema()["ui:order"][:3] == ["endpoint", "login", "password"]


def test_the_connection_url_is_masked_in_failure_events():
    """The runner attaches the saved settings to every failure event; a password typed into the URL must not go out."""
    from app.services.redaction import redact_config_data
    data = {**AUTH, "endpoint": "https://bob:s3cretPW@api.itrack.live"}
    config_data = {"configurations": [{"action": {"value": "auth"}, "data": data}]}
    redacted = redact_config_data(config_data, action_id="pull_observations",
                                  config_models={"auth": AuthenticateConfig})
    assert "s3cretPW" not in str(redacted) and PASSWORD not in str(redacted)


def test_pull_config_defaults_to_7_days_and_trucks():
    config = PullObservationsConfig()
    assert config.initial_lookback_days == 7 and config.subject_type == "truck"


@pytest.mark.parametrize("days", [0, 8])
def test_pull_config_lookback_is_bounded(days):
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(initial_lookback_days=days)


@pytest.mark.parametrize("value, expected", [(None, "truck"), ("", "truck"), ("  ", "truck"), (" Car ", "car")])
def test_the_subject_type_is_a_lowercase_slug_with_truck_as_the_default(value, expected):
    assert PullObservationsConfig(subject_type=value).subject_type == expected


def test_a_subject_type_too_long_for_earthranger_is_refused():
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(subject_type="x" * 41)


# The Connection URL

def test_v1s_plain_http_endpoint_is_refused_naming_the_https_one():
    with pytest.raises(IntegrationConfigurationError) as raised:
        handlers._base_url("http://api.itrack.live")
    assert "https://api.itrack.live" in raised.value.message


@pytest.mark.parametrize("endpoint", ["api.itrack.live", "https://", "https://api.itrack.live?x=1",
                                      "https://api.itrack.live/#top"])
def test_the_connection_url_must_be_a_plain_https_api_root(endpoint):
    with pytest.raises(IntegrationConfigurationError):
        handlers._base_url(endpoint)


@pytest.mark.parametrize("endpoint", ["https://api.itrack.live:0", "https://api.itrack.live:port",
                                      "https://api itrack.live"])
def test_the_connection_url_needs_a_valid_host_and_port(endpoint):
    with pytest.raises(IntegrationConfigurationError):
        handlers._base_url(endpoint)


@pytest.mark.parametrize("endpoint", ["https://bob:s3cretPW@api.itrack.live", "https://bob@api.itrack.live",
                                      "https://bob:pa#ss@api.itrack.live", "https://@api.itrack.live"])
def test_a_connection_url_with_a_user_name_or_password_is_refused_without_repeating_them(endpoint):
    with pytest.raises(IntegrationConfigurationError) as raised:
        handlers._base_url(endpoint)
    assert "s3cretPW" not in raised.value.message and "bob" not in raised.value.message


@pytest.mark.parametrize("endpoint", ["https://api.itrack.live:8443", "https://10.0.0.5/api", "https://api.itrack.live/"])
def test_a_connection_url_with_a_port_a_path_or_an_ip_is_accepted(endpoint):
    assert handlers._base_url(endpoint) == endpoint


def test_invalid_stored_settings_name_the_fields_not_the_values():
    with pytest.raises(IntegrationConfigurationError) as raised:
        handlers._get_credentials(make_integration(auth_data={"login": " ", "password": PASSWORD}))
    assert "login" in raised.value.message and PASSWORD not in raised.value.message


def test_a_connection_without_credentials_is_a_configuration_error():
    with pytest.raises(IntegrationConfigurationError):
        handlers._get_credentials(make_integration(auth_data=None))


# The connection test

@pytest.fixture
def api():
    fake = FakeNavixy()
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


async def check(data=None, integration=None):
    config = AuthenticateConfig.parse_obj(data or {**AUTH, "endpoint": BASE_URL})
    return await handlers.action_auth(integration=integration or make_integration(), action_config=config)


@pytest.mark.asyncio
async def test_valid_credentials_log_in_and_read_the_time_zone(api):
    assert await check() == {"valid_credentials": True}
    assert api.logins == 1
    assert [request.url.path for request in api.requests] == ["/user/auth", "/user/settings/read"]


@pytest.mark.asyncio
async def test_a_wrong_password_is_reported_as_invalid_credentials_after_one_attempt(api):
    result = await check({**AUTH, "password": "wrong", "endpoint": BASE_URL})
    assert result["valid_credentials"] is False
    assert "Check the login and password" in result["error"] and "102" in result["error"]
    assert api.logins == 1  # never retried: repeated refusals may lock the account


@pytest.mark.asyncio
async def test_the_connection_test_uses_the_url_in_the_form_not_the_saved_one(api):
    integration = make_integration(endpoint="https://elsewhere.example.test")
    assert await check(integration=integration) == {"valid_credentials": True}


@pytest.mark.asyncio
async def test_an_http_connection_url_is_reported_as_invalid_settings(api):
    result = await check({**AUTH, "endpoint": "http://api.itrack.live"})
    assert result["valid_credentials"] is False and "https://" in result["error"]
    assert not api.requests


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, error", [
    (navixy_error(15, 429), IntegrationRateLimitError),
    (httpx.Response(503, text="down"), IntegrationBadResponseError),
    (httpx.Response(200, text="<html>not navixy</html>"), IntegrationBadResponseError),
    (httpx.ConnectError("refused"), IntegrationConnectionError),
])
async def test_failures_that_say_nothing_about_the_credentials_fail_the_check(api, answer, error):
    api.fail("user/auth", answer)
    with pytest.raises(error):
        await check()


@pytest.mark.asyncio
async def test_an_unknown_time_zone_fails_the_check(api):
    api.zone = "Mars/Olympus"
    api.settings_answer = httpx.Response(200, json={"success": True, "settings": {"time_zone": "Mars/Olympus"}})
    with pytest.raises(IntegrationBadResponseError):
        await check()
