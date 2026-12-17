"""Tests for the iTrack (Navixy) API client.

Answers are the shapes Navixy's docs give and v1 read (plan.md section 0), with the error codes the plan lists.
"""
import traceback
from datetime import datetime, timezone
from urllib.parse import parse_qs
from zoneinfo import ZoneInfo

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import (
    ITrackApiError,
    ITrackAuthError,
    ITrackBadResponse,
    ITrackConnectionError,
    ITrackRateLimited,
    ITrackRequestRejected,
    ITrackSessionEnded,
    ITrackTrackerRefused,
    ITrackWindowTooLong,
    Session,
)
from app.actions.tests.fake_navixy import navixy_error

BASE_URL = "https://itrack.example.test"
PASSWORD = "p&ss+w=rd%Zq9"
SESSION = Session("HASHc0ffee0123456789")
SECRETS = (PASSWORD, SESSION.hash)
JOBURG = ZoneInfo("Africa/Johannesburg")
START = datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc)
END = datetime(2026, 12, 15, 8, 0, tzinfo=timezone.utc)


def leaks(error: BaseException) -> list:
    """The secrets that show in an error's text or its full traceback (chained causes too)."""
    text = str(error) + "".join(traceback.format_exception(type(error), error, error.__traceback__))
    return [secret for secret in SECRETS if secret in text]


def form(request: httpx.Request) -> dict:
    return {key: values[0] for key, values in parse_qs(request.content.decode(), keep_blank_values=True).items()}


def point(get_time="2026-12-15 09:55:00", **fields):
    return {"get_time": get_time, "lat": -25.7, "lng": 28.2, "alt": 1300, "heading": 90, "speed": 40,
            "satellites": 9, "mileage": 1.5, "address": "Pretoria", "buffered": False, **fields}


# Login

@pytest.mark.asyncio
async def test_login_posts_an_encoded_form_and_reads_the_hash():
    with respx.mock:
        route = respx.post(f"{BASE_URL}/user/auth").mock(
            return_value=httpx.Response(200, json={"success": True, "hash": "HASHc0ffee0123456789"}))
        session = await client.login(BASE_URL, "fleet1", PASSWORD)
    assert session == SESSION
    request = route.calls.last.request
    # v1 built "login=…&password=…" by hand, so "&", "+", "=" and "%" changed the password in transit.
    assert form(request) == {"login": "fleet1", "password": PASSWORD}
    assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
    assert "Authorization" not in request.headers and not request.url.query


@pytest.mark.asyncio
async def test_a_trailing_slash_on_the_api_root_is_ignored():
    with respx.mock:
        route = respx.post(f"{BASE_URL}/user/auth").mock(
            return_value=httpx.Response(200, json={"success": True, "hash": "h"}))
        await client.login(BASE_URL + "/", "fleet1", PASSWORD)
    assert route.called


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [102, 103, 248])
async def test_a_refused_login_is_an_auth_error(code):
    with respx.mock:
        respx.post(f"{BASE_URL}/user/auth").mock(return_value=navixy_error(code, description="Wrong login or password"))
        with pytest.raises(ITrackAuthError) as raised:
            await client.login(BASE_URL, "fleet1", PASSWORD)
    assert raised.value.code == code and raised.value.status_code == 400
    assert "Check the login and password" in str(raised.value)
    assert not leaks(raised.value)


@pytest.mark.asyncio
async def test_a_rate_limited_login_is_not_a_refusal():
    with respx.mock:
        respx.post(f"{BASE_URL}/user/auth").mock(return_value=navixy_error(15, 429))
        with pytest.raises(ITrackRateLimited):
            await client.login(BASE_URL, "fleet1", PASSWORD)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [httpx.Response(200, json={"success": True}),
                                    httpx.Response(200, json={"success": True, "hash": "  "}),
                                    httpx.Response(200, text="<html>portal</html>")])
async def test_a_login_answer_without_a_hash_is_unreadable(answer):
    with respx.mock:
        respx.post(f"{BASE_URL}/user/auth").mock(return_value=answer)
        with pytest.raises(ITrackBadResponse):
            await client.login(BASE_URL, "fleet1", PASSWORD)


# The session hash travels in a header, never in a URL or a form

@pytest.mark.asyncio
async def test_every_call_sends_the_hash_in_the_authorization_header_only():
    with respx.mock:
        settings = respx.post(f"{BASE_URL}/user/settings/read").mock(return_value=httpx.Response(
            200, json={"success": True, "settings": {"time_zone": "Africa/Johannesburg"}}))
        trackers = respx.post(f"{BASE_URL}/tracker/list").mock(
            return_value=httpx.Response(200, json={"success": True, "list": []}))
        track = respx.post(f"{BASE_URL}/track/read").mock(
            return_value=httpx.Response(200, json={"success": True, "list": []}))
        await client.get_time_zone(BASE_URL, SESSION)
        await client.list_trackers(BASE_URL, SESSION)
        await client.read_track(BASE_URL, SESSION, "4711", START, END, JOBURG)
    for route in (settings, trackers, track):
        request = route.calls.last.request
        assert request.headers["Authorization"] == f"NVX {SESSION.hash}"
        assert not request.url.query and SESSION.hash not in request.content.decode()
        assert request.headers["Content-Length"]  # iTrack answers a POST without one with HTTP 412


# Navixy's status code decides, not the HTTP status

@pytest.mark.asyncio
@pytest.mark.parametrize("answer, error, code", [
    (navixy_error(3), ITrackSessionEnded, 3),
    (navixy_error(4), ITrackSessionEnded, 4),
    (navixy_error(208, 403), ITrackTrackerRefused, 208),
    (navixy_error(201), ITrackTrackerRefused, 201),
    (navixy_error(204), ITrackTrackerRefused, 204),
    (navixy_error(211, 403), ITrackWindowTooLong, 211),
    (navixy_error(15, 429), ITrackRateLimited, 15),
    (navixy_error(15, 400), ITrackRateLimited, 15),
    (navixy_error(7), ITrackApiError, 7),
])
async def test_track_read_errors_are_told_apart_by_their_code(answer, error, code):
    with respx.mock:
        respx.post(f"{BASE_URL}/track/read").mock(return_value=answer)
        with pytest.raises(error) as raised:
            await client.read_track(BASE_URL, SESSION, "4711", START, END, JOBURG)
    assert type(raised.value) is error and raised.value.code == code
    assert not leaks(raised.value)


def test_a_blocked_tracker_is_told_from_an_unknown_one():
    blocked = ITrackTrackerRefused(what="track", code=208, description=None, status_code=403)
    unknown = ITrackTrackerRefused(what="track", code=201, description=None, status_code=400)
    assert blocked.blocked and not unknown.blocked


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, error", [
    (httpx.Response(429), ITrackRateLimited),
    (httpx.Response(502, text="<html>Bad gateway</html>"), ITrackRequestRejected),
    (httpx.Response(404, text="not found"), ITrackRequestRejected),
    (httpx.Response(200, text="<html>maintenance</html>"), ITrackBadResponse),
    (httpx.Response(200, json=["no", "success"]), ITrackBadResponse),
    (httpx.Response(200, json={"success": True, "list": {"not": "a list"}}), ITrackBadResponse),
])
async def test_answers_that_arent_navixys(answer, error):
    with respx.mock:
        respx.post(f"{BASE_URL}/tracker/list").mock(return_value=answer)
        with pytest.raises(error):
            await client.list_trackers(BASE_URL, SESSION)


@pytest.mark.asyncio
@pytest.mark.parametrize("exception, unreachable, invalid_url", [
    (httpx.ConnectError("refused"), True, False),
    (httpx.ConnectTimeout("slow"), True, False),
    (httpx.ReadTimeout("slow answer"), False, False),
    (httpx.RemoteProtocolError("cut off"), False, False),
    (httpx.UnsupportedProtocol("ftp"), False, True),
])
async def test_connection_failures_carry_no_request(exception, unreachable, invalid_url):
    with respx.mock:
        respx.post(f"{BASE_URL}/user/auth").mock(side_effect=exception)
        with pytest.raises(ITrackConnectionError) as raised:
            await client.login(BASE_URL, "fleet1", PASSWORD)
    assert raised.value.unreachable is unreachable and raised.value.invalid_url is invalid_url
    # Raised outside the except block, so the httpx error (and its request, with the form) isn't chained in.
    assert raised.value.__context__ is None and raised.value.__cause__ is None
    assert not leaks(raised.value)


# Time zone

@pytest.mark.asyncio
async def test_the_time_zone_is_read_from_user_settings_as_v1_did():
    with respx.mock:
        respx.post(f"{BASE_URL}/user/settings/read").mock(return_value=httpx.Response(
            200, json={"success": True, "settings": {"time_zone": "Africa/Johannesburg"}}))
        info = respx.post(f"{BASE_URL}/user/get_info")
        assert await client.get_time_zone(BASE_URL, SESSION) == "Africa/Johannesburg"
    assert not info.called


@pytest.mark.asyncio
@pytest.mark.parametrize("settings_answer", [
    navixy_error(13, description="Operation not permitted"),
    httpx.Response(200, json={"success": True, "settings": {"locale": "en"}}),
])
async def test_user_get_info_is_the_fallback_for_the_time_zone(settings_answer):
    """user/settings/read isn't in Navixy's current docs, which read the time zone from user/get_info (to verify)."""
    with respx.mock:
        respx.post(f"{BASE_URL}/user/settings/read").mock(return_value=settings_answer)
        respx.post(f"{BASE_URL}/user/get_info").mock(return_value=httpx.Response(
            200, json={"success": True, "user_info": {"time_zone": "Europe/Lisbon"}}))
        assert await client.get_time_zone(BASE_URL, SESSION) == "Europe/Lisbon"


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [httpx.Response(404, text="no such call"), httpx.Response(405),
                                    httpx.Response(200, text="<html>?</html>")])
async def test_a_host_without_user_settings_read_falls_back_to_user_get_info(answer):
    with respx.mock:
        respx.post(f"{BASE_URL}/user/settings/read").mock(return_value=answer)
        respx.post(f"{BASE_URL}/user/get_info").mock(return_value=httpx.Response(
            200, json={"success": True, "user_info": {"time_zone": "Europe/Lisbon"}}))
        assert await client.get_time_zone(BASE_URL, SESSION) == "Europe/Lisbon"


@pytest.mark.asyncio
async def test_a_server_error_on_user_settings_is_raised_not_hidden_by_the_fallback():
    with respx.mock:
        respx.post(f"{BASE_URL}/user/settings/read").mock(return_value=navixy_error(1, 500, "Database error"))
        info = respx.post(f"{BASE_URL}/user/get_info")
        with pytest.raises(ITrackApiError):
            await client.get_time_zone(BASE_URL, SESSION)
    assert not info.called


@pytest.mark.asyncio
async def test_a_navixy_error_with_a_server_status_keeps_it():
    with respx.mock:
        respx.post(f"{BASE_URL}/tracker/list").mock(return_value=navixy_error(1, 500, "Database error"))
        with pytest.raises(ITrackApiError) as raised:
            await client.list_trackers(BASE_URL, SESSION)
    assert raised.value.status_code == 500 and raised.value.code == 1


@pytest.mark.asyncio
async def test_no_time_zone_anywhere_is_an_unreadable_answer():
    with respx.mock:
        respx.post(f"{BASE_URL}/user/settings/read").mock(
            return_value=httpx.Response(200, json={"success": True, "settings": {}}))
        respx.post(f"{BASE_URL}/user/get_info").mock(
            return_value=httpx.Response(200, json={"success": True, "user_info": {}}))
        with pytest.raises(ITrackBadResponse):
            await client.get_time_zone(BASE_URL, SESSION)


@pytest.mark.asyncio
@pytest.mark.parametrize("code, error", [(4, ITrackSessionEnded), (15, ITrackRateLimited)])
async def test_a_session_or_rate_limit_error_on_settings_is_not_hidden_by_the_fallback(code, error):
    with respx.mock:
        respx.post(f"{BASE_URL}/user/settings/read").mock(return_value=navixy_error(code))
        info = respx.post(f"{BASE_URL}/user/get_info")
        with pytest.raises(error):
            await client.get_time_zone(BASE_URL, SESSION)
    assert not info.called


def test_unknown_time_zones_are_none():
    assert client.time_zone("Africa/Johannesburg") == JOBURG
    assert client.time_zone("Mars/Olympus") is None and client.time_zone("") is None and client.time_zone(None) is None


# Tracker list

@pytest.mark.asyncio
async def test_the_tracker_list_reads_ids_labels_clones_and_blocked_trackers():
    items = [
        {"id": 4711, "label": "Truck 12", "clone": False, "source": {"id": 1, "blocked": False}},
        {"id": 4712, "label": "  ", "clone": True, "source": {"id": 2, "blocked": True}},
        {"id": 4713},
        {"label": "no id"},
        "not an object",
    ]
    with respx.mock:
        respx.post(f"{BASE_URL}/tracker/list").mock(
            return_value=httpx.Response(200, json={"success": True, "list": items}))
        trackers = await client.list_trackers(BASE_URL, SESSION)
    assert [tuple(tracker) for tracker in trackers] == [
        ("4711", "Truck 12", False, False), ("4712", None, True, True), ("4713", None, False, False)]
    assert trackers.unreadable == 2


# Track

@pytest.mark.asyncio
async def test_track_read_sends_the_window_in_the_accounts_time_zone_and_reads_points_back_to_utc():
    with respx.mock:
        route = respx.post(f"{BASE_URL}/track/read").mock(return_value=httpx.Response(
            200, json={"success": True, "list": [point(gsm_lbs=True)], "limit_exceeded": False}))
        track = await client.read_track(BASE_URL, SESSION, "4711", START, END, JOBURG)
    assert form(route.calls.last.request) == {
        "tracker_id": "4711", "from": "2026-12-15 08:00:00", "to": "2026-12-15 10:00:00"}
    [only] = track
    assert only.recorded_at == datetime(2026, 12, 15, 7, 55, tzinfo=timezone.utc)
    assert (only.latitude, only.longitude) == (-25.7, 28.2)
    assert only.additional == {"address": "Pretoria", "alt": 1300, "buffered": False, "heading": 90,
                               "mileage": 1.5, "satellites": 9, "speed": 40, "gsm_lbs": True}
    assert not track.limit_exceeded


@pytest.mark.asyncio
async def test_a_clipped_track_says_so():
    with respx.mock:
        respx.post(f"{BASE_URL}/track/read").mock(return_value=httpx.Response(
            200, json={"success": True, "list": [point()], "limit_exceeded": True}))
        track = await client.read_track(BASE_URL, SESSION, "4711", START, END, JOBURG)
    assert track.limit_exceeded


def test_whole_number_fields_are_truncated_as_v1s_model_did():
    parsed = client.parse_point(point(speed=40.7, heading="91.9", alt=None, satellites="x"), JOBURG)
    assert parsed.additional["speed"] == 40 and parsed.additional["heading"] == 91
    # v1 dropped the tracker's whole window over a value it couldn't read; v2 sends the point without it.
    assert parsed.additional["alt"] is None and parsed.additional["satellites"] is None


@pytest.mark.parametrize("item", [
    point(lat=None), point(lng="east"), {k: v for k, v in point().items() if k != "lat"},
    point(get_time=None), point(get_time="15/12/2026 09:55"), {k: v for k, v in point().items() if k != "get_time"},
    "not an object",
])
def test_points_without_a_usable_time_or_position_are_counted_not_raised(item):
    track = client.parse_track([point(), item], JOBURG)
    assert len(track) == 1 and track.unreadable == 1 and track.sample


def test_points_without_the_optional_fields_are_sent_with_nulls():
    parsed = client.parse_point({"get_time": "2026-12-15 09:55:00", "lat": 1, "lng": 2}, JOBURG)
    assert parsed.additional == dict.fromkeys(
        ("address", "alt", "buffered", "heading", "mileage", "satellites", "speed", "gsm_lbs"))


def test_an_offset_on_a_time_is_honoured():
    parsed = client.parse_local("2026-12-15 09:55:00+00:00", JOBURG)
    assert parsed == datetime(2026, 12, 15, 9, 55, tzinfo=timezone.utc)


def test_an_hour_that_happens_twice_is_read_as_its_first_occurrence():
    """v1 (pytz, is_dst=False) read it as the second; plan.md section 0 records the change."""
    new_york = ZoneInfo("America/New_York")
    assert client.parse_local("2026-11-01 01:30:00", new_york) == datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc)


def test_the_session_never_shows_in_a_repr():
    assert SESSION.hash not in repr(SESSION) and SESSION.hash not in repr([SESSION])
