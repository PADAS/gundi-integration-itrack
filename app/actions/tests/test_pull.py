"""Tests for the Pull Observations action.

Scenarios follow cdip-integrations/itrack/itrack_v2_migration.feature; the fake iTrack API is in fake_navixy.py.
"""
import asyncio
import logging
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
import stamina
from gundi_client_v2.errors import AuthenticationError, GundiAPIError

from app.actions import handlers
from app.actions.configurations import PullObservationsConfig
from app.actions.tests.fake_navixy import (
    BASE_URL,
    DAY,
    HOST,
    HOUR,
    LOGIN,
    MINUTE,
    NOW,
    PASSWORD,
    FakeNavixy,
    InMemoryState,
    epoch,
    iso,
    local,
    navixy_error,
)
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)
from app.services.retry_policies import is_retryable_failure

NOW_S = int(NOW)


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def api(mocker):
    fake = FakeNavixy()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
    mocker.patch.object(handlers, "_now", side_effect=lambda: fake.now)
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    return SimpleNamespace(id=uuid.uuid4(), base_url="https://ignored.example.test/",
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"),
                                                           data={"login": LOGIN, "password": PASSWORD,
                                                                 "endpoint": BASE_URL})])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


async def read_up_to(state, integration, *tracker_ids, at=NOW_S - 10 * MINUTE, sent=()):
    """Trackers last read up to `at` (10 minutes ago by default), so a run reads one short window for each."""
    for tracker_id in tracker_ids:
        await state.set_tracker(integration, tracker_id, read_to=at, sent=list(sent))


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def sent_times(sent, source=None):
    return [o["recorded_at"] for o in observations(sent) if source is None or o["source"] == source]


def titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def reads(api, tracker_id=None):
    return [(t, start, end) for t, start, end in api.track_reads if tracker_id is None or t == str(tracker_id)]


def gundi_error(status):
    return GundiAPIError(status, "rejected")


# The observation

@pytest.mark.asyncio
async def test_a_point_becomes_one_observation_as_v1_shaped_it(api, state, sent, warnings, integration):
    api.add_tracker(4711, label="Truck 12")
    api.add_point(4711, epoch("2026-12-15 09:55:00"), lat=-25.7, lng=28.2, alt=1300, heading=90, speed=40,
                  satellites=9, mileage=1.5, address="Pretoria", buffered=False, gsm_lbs=True)

    result = await pull(integration)

    assert observations(sent) == [{
        "source": "4711",
        "source_name": "Truck 12",
        "subject_type": "truck",
        "type": "tracking-device",
        "recorded_at": "2026-12-15T07:55:00+00:00",  # local 09:55 in Johannesburg (UTC+2)
        "location": {"lat": -25.7, "lon": 28.2},
        "additional": {"address": "Pretoria", "alt": 1300, "buffered": False, "heading": 90, "mileage": 1.5,
                       "satellites": 9, "speed": 40, "gsm_lbs": True},
    }]
    assert result["observations_sent"] == 1 and result["trackers"] == 1 and result["time_zone"] == "Africa/Johannesburg"
    assert not warnings.called


@pytest.mark.asyncio
async def test_a_tracker_without_a_label_is_named_after_its_id(api, state, sent, integration):
    api.add_tracker(4711, label="")
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await pull(integration)
    assert observations(sent)[0]["source_name"] == "4711"


@pytest.mark.asyncio
async def test_the_connections_subject_type_is_sent(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await pull(integration, subject_type="Car")
    assert observations(sent)[0]["subject_type"] == "car"


@pytest.mark.asyncio
async def test_speed_heading_altitude_and_satellites_are_whole_numbers(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE, speed=40.7, heading=90.9, alt=1300.2, satellites=9.0)
    await pull(integration)
    additional = observations(sent)[0]["additional"]
    assert [additional[key] for key in ("speed", "heading", "alt", "satellites")] == [40, 90, 1300, 9]


# Authentication and the session

@pytest.mark.asyncio
async def test_each_run_logs_in_once_and_sends_the_hash_in_a_header_only(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_tracker(4712)
    await read_up_to(state, integration, 4711, 4712)

    await pull(integration)
    await pull(integration)

    assert api.logins == 2
    for request in api.requests:
        assert not request.url.query
        if request.url.path != "/user/auth":
            assert request.headers["Authorization"].startswith("NVX HASH")
            assert "HASH" not in request.content.decode()


@pytest.mark.asyncio
async def test_a_session_that_ends_mid_run_is_renewed_once(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711)
    api.fail(4711, "end_session", None)

    result = await pull(integration)

    assert api.logins == 2 and result["observations_sent"] == 1
    assert len(reads(api, 4711)) == 2  # the request is repeated with the new session


@pytest.mark.asyncio
async def test_trackers_reading_at_once_share_one_renewal(api, integration):
    """Trackers whose reads were refused with the same ended session get one new session between them."""
    run_api = handlers._Api(handlers._get_credentials(integration))
    await run_api.login()
    ended = run_api.session
    error = handlers.ITrackSessionEnded(what="track", code=4, description=None, status_code=400)

    renewed = await asyncio.gather(*(run_api._renew(ended, error) for _ in range(4)))

    assert api.logins == 2 and len(set(renewed)) == 1 and renewed[0] != ended
    # A session refused after the renewal isn't renewed again this run.
    with pytest.raises(handlers.ITrackSessionEnded):
        await run_api._renew(renewed[0], error)


@pytest.mark.asyncio
async def test_a_second_ended_session_in_a_run_fails_that_tracker_not_the_run(api, state, sent, warnings, integration):
    api.add_tracker(4711)
    api.add_tracker(4712)
    api.add_point(4712, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711, 4712)
    api.fail(4711, 4)  # every time, whatever the session

    result = await pull(integration)

    assert api.logins == 2
    assert result["trackers_skipped"] == 1 and sent_times(sent, "4712")
    assert any(title.startswith("Could not read 1 tracker this run") for title in titles(warnings))


@pytest.mark.asyncio
async def test_a_wrong_user_hash_mid_run_is_renewed_too(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711)
    api.fail(4711, 3, None)
    result = await pull(integration)
    assert api.logins == 2 and result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_a_renewal_that_times_out_is_tried_again_by_the_next_tracker(api, state, sent, integration):
    """Review finding 5: a passing failure of the renewal used up the run's one renewal, failing every tracker."""
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
        api.add_point(tracker_id, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711, 4712)
    api.fail("user/auth", None, httpx.ReadTimeout("slow"), httpx.ReadTimeout("slow"), httpx.ReadTimeout("slow"),
             None)
    api.fail(4711, "end_session", None)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(handlers, "TRACKER_CONCURRENCY", 1)
        result = await pull(integration)

    assert result["trackers_skipped"] == 1 and sent_times(sent, "4712")


@pytest.mark.asyncio
async def test_a_navixy_error_with_a_server_status_is_retried_and_redelivered(api, state, sent, integration):
    """Review finding 2: a 5xx with a Navixy status in the body was final."""
    api.fail("tracker/list", navixy_error(1, 500, "Database error"))
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert raised.value.status_code == 500 and is_retryable_failure(raised.value)
    assert sum(1 for r in api.requests if r.url.path == "/tracker/list") == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("setup, redelivered", [
    ("wrong_password", False), ("unreachable", True), ("malformed_list", False), ("tracker_5xx", True),
    ("rate_limited", True),
])
async def test_which_failed_runs_pubsub_redelivers(api, state, sent, integration, setup, redelivered):
    """The feature's table, checked against the template's real retry policy."""
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711)
    if setup == "wrong_password":
        integration.configurations[0].data["password"] = "wrong"
    elif setup == "unreachable":
        api.fail("user/auth", httpx.ConnectError("refused"))
    elif setup == "malformed_list":
        api.fail("tracker/list", httpx.Response(200, json={"success": True, "list": "nope"}))
    elif setup == "tracker_5xx":
        api.fail(4711, httpx.Response(503, text="down"))
    else:
        api.fail("tracker/list", 15)
    with pytest.raises(IntegrationError) as raised:
        await pull(integration)
    assert is_retryable_failure(raised.value) is redelivered


@pytest.mark.asyncio
async def test_a_rate_limit_and_a_gundi_error_together_still_save_the_pause(api, state, sent, integration):
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
        api.add_point(tracker_id, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711, 4712)
    api.fail(4712, 15)
    sent.side_effect = gundi_error(503)
    with pytest.raises((IntegrationRateLimitError, GundiAPIError)):
        await pull(integration)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)


@pytest.mark.asyncio
async def test_a_run_the_runner_cancels_saves_where_it_stopped(api, state, sent, integration):
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
    await read_up_to(state, integration, 4711, 4712)
    started = asyncio.Event()

    async def slow(observations, integration_id):
        started.set()
        await asyncio.sleep(3600)
    sent.side_effect = slow
    api.add_point(4711, NOW_S - 5 * MINUTE)

    task = asyncio.ensure_future(pull(integration))
    await asyncio.wait_for(started.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert state.get(integration, handlers.RESUME_SOURCE_ID) == {"tracker": "4711"}
    assert state.get(integration, handlers.RUN_LOCK_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_refused_login_ends_the_run_without_redelivery_and_pauses_the_connection(api, state, sent,
                                                                                         integration):
    integration.configurations[0].data["password"] = "wrong"
    api.add_tracker(4711)

    with pytest.raises(IntegrationAuthError) as raised:
        await pull(integration)

    assert raised.value.status_code == 400 and "Check the login and password" in str(raised.value)
    assert api.logins == 1 and not reads(api)
    pause = state.get(integration, handlers.PAUSE_SOURCE_ID)
    assert pause["until"] == NOW + handlers.PAUSE_SECONDS

    # The next scheduled run (10 minutes later) doesn't try the wrong password again.
    api.now += 10 * MINUTE
    result = await pull(integration)
    assert "Paused until" in result["skipped"] and api.logins == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["user/auth", "tracker/list", "4711"])
async def test_rate_limiting_pauses_the_connection_for_15_minutes(api, state, sent, integration, where):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711)
    api.fail(where, 15)

    with pytest.raises(IntegrationRateLimitError) as raised:
        await pull(integration)
    assert "No run calls iTrack until" in str(raised.value)
    calls = len(api.requests)

    api.now += 10 * MINUTE
    result = await pull(integration)
    assert "Paused until" in result["skipped"] and len(api.requests) == calls  # iTrack isn't called at all

    api.now += 10 * MINUTE
    api.fail(where, None)
    result = await pull(integration)
    assert result["observations_sent"] == 1
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None  # cleared once a run gets through


@pytest.mark.asyncio
async def test_a_damaged_pause_is_ignored(api, state, sent, integration):
    api.add_tracker(4711)
    await state.set_state(str(integration.id), "pull_observations", {"until": NOW + 30 * DAY},
                          source_id=handlers.PAUSE_SOURCE_ID)
    result = await pull(integration)
    assert "skipped" not in result


# A run that can't work at all ends in an error

@pytest.mark.asyncio
async def test_itrack_unreachable_ends_in_a_retryable_error(api, state, sent, integration):
    api.fail("user/auth", httpx.ConnectError("refused"))
    with pytest.raises(IntegrationConnectionError) as raised:
        await pull(integration)
    assert raised.value.status_code is None
    assert api.logins == 3  # retried within the run


@pytest.mark.asyncio
async def test_a_malformed_tracker_list_ends_in_an_error_that_isnt_redelivered(api, state, sent, integration):
    api.fail("tracker/list", httpx.Response(200, json={"success": True, "list": "nope"}))
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert raised.value.status_code == 400


@pytest.mark.asyncio
async def test_every_tracker_failing_on_a_server_error_ends_in_a_retryable_error(api, state, sent, integration):
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
        api.fail(tracker_id, httpx.Response(502, text="bad gateway"))
    await read_up_to(state, integration, 4711, 4712)
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert raised.value.status_code == 502


@pytest.mark.asyncio
async def test_every_tracker_refused_ends_in_an_error(api, state, sent, integration):
    api.add_tracker(4711)
    api.fail(4711, 201)
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert raised.value.status_code == 400


@pytest.mark.asyncio
async def test_a_missing_time_zone_ends_the_run_and_reads_no_tracker(api, state, sent, integration):
    api.add_tracker(4711)
    api.settings_answer = httpx.Response(200, json={"success": True, "settings": {}})
    api.info_answer = httpx.Response(200, json={"success": True, "user_info": {}})
    with pytest.raises(IntegrationBadResponseError):
        await pull(integration)
    assert not reads(api)


@pytest.mark.asyncio
async def test_the_time_zone_falls_back_to_user_get_info(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    api.fail("user/settings/read", 13)
    result = await pull(integration)
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_an_account_without_trackers_completes_with_nothing_sent(api, state, sent, integration):
    result = await pull(integration)
    assert result["trackers"] == 0 and not sent.called


@pytest.mark.asyncio
async def test_a_header_the_host_doesnt_accept_is_named_in_the_error(api, state, sent, integration, mocker):
    """Whether iTrack's host takes the hash in the header is to verify (plan.md section 0)."""
    mocker.patch.object(handlers.client, "_headers", return_value={})
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert "Authorization header" in str(raised.value) and raised.value.status_code == 400
    assert api.logins == 2  # renewed once, then given up


@pytest.mark.asyncio
async def test_a_session_refused_for_every_tracker_even_after_renewal_is_named(api, state, sent, integration):
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
        api.fail(tracker_id, 4)
    await read_up_to(state, integration, 4711, 4712)
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert "Authorization header" in str(raised.value) and api.logins == 2


# Windows and the time zone

@pytest.mark.asyncio
async def test_a_new_tracker_is_read_from_7_days_back_in_24_hour_windows(api, state, sent, integration):
    api.add_tracker(4711)
    await pull(integration)
    windows = reads(api, 4711)
    assert len(windows) == 7
    assert windows[0][1] == NOW_S - 7 * DAY and windows[-1][2] == NOW_S
    assert all(end - start == DAY for _, start, end in windows)
    assert [start for _, start, _ in windows[1:]] == [end for _, _, end in windows[:-1]]
    assert state.tracker(integration, 4711)["read_to"] == NOW_S


@pytest.mark.asyncio
async def test_windows_are_sent_in_the_accounts_time_zone(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S)
    await pull(integration)
    request = next(r for r in api.requests if r.url.path == "/track/read")
    body = request.content.decode()
    assert "to=2026-12-15+10%3A00%3A00" in body and "from=2026-12-15+09%3A30%3A00" in body


@pytest.mark.asyncio
async def test_the_first_runs_lookback_can_be_shorter(api, state, sent, integration):
    api.add_tracker(4711)
    await pull(integration, initial_lookback_days=1)
    assert reads(api, 4711) == [("4711", NOW_S - DAY, NOW_S)]


@pytest.mark.asyncio
async def test_later_reads_start_30_minutes_before_the_previous_read_ended(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=epoch("2026-12-15 09:50:00"))
    await pull(integration)
    assert reads(api, 4711) == [("4711", epoch("2026-12-15 09:20:00"), NOW_S)]


@pytest.mark.asyncio
async def test_a_tracker_read_long_ago_is_read_no_further_back_than_7_days(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S - 20 * DAY)
    await pull(integration)
    assert reads(api, 4711)[0][1] == NOW_S - 7 * DAY


@pytest.mark.asyncio
async def test_a_late_point_within_the_overlap_is_sent_and_the_overlap_sends_nothing_twice(api, state, sent,
                                                                                         integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 2 * MINUTE)
    await pull(integration, initial_lookback_days=1)
    assert len(sent_times(sent)) == 1

    # Ten minutes on, the tracker uploads a buffered point dated 15 minutes before the last read ended.
    api.now += 10 * MINUTE
    api.add_point(4711, NOW_S - 15 * MINUTE, buffered=True)
    api.add_point(4711, NOW_S + 5 * MINUTE)
    sent.reset_mock()
    result = await pull(integration)

    assert sent_times(sent) == [iso(NOW_S - 15 * MINUTE), iso(NOW_S + 5 * MINUTE)]
    assert result["dropped"]["already_sent"] == 1  # the point the previous run sent, read again in the overlap


@pytest.mark.asyncio
async def test_a_point_later_than_the_overlap_is_lost_as_in_v1(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S)
    api.now += 10 * MINUTE
    api.add_point(4711, NOW_S - 45 * MINUTE, buffered=True)
    await pull(integration)
    assert not sent.called


@pytest.mark.asyncio
async def test_the_sent_list_keeps_only_times_the_next_overlap_can_read_again(api, state, sent, integration):
    api.add_tracker(4711)
    for minutes in (50, 40, 20, 5):
        api.add_point(4711, NOW_S - minutes * MINUTE)
    await pull(integration, initial_lookback_days=1)
    saved = state.tracker(integration, 4711)
    assert saved["read_to"] == NOW_S
    assert saved["sent"] == [NOW_S - 20 * MINUTE, NOW_S - 5 * MINUTE]


@pytest.mark.asyncio
async def test_a_point_dated_in_the_future_is_skipped_and_the_read_never_passes_now(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711)
    # Navixy selects by GPS time, so a point dated after `to` comes only from an error (in the time zone, say).
    ok = {"get_time": local(NOW_S - 4 * MINUTE), "lat": -25.7, "lng": 28.2}
    future = {"get_time": local(NOW_S + 30 * MINUTE), "lat": -25.7, "lng": 28.2}
    api.fail(4711, httpx.Response(200, json={"success": True, "list": [future, ok], "limit_exceeded": False}))
    result = await pull(integration)
    assert sent_times(sent) == [iso(NOW_S - 4 * MINUTE)]
    assert result["dropped"]["in_the_future"] == 1
    assert state.tracker(integration, 4711)["read_to"] <= NOW_S + handlers.FUTURE_TOLERANCE_SECONDS


@pytest.mark.asyncio
async def test_a_damaged_saved_state_is_ignored_not_fatal(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_tracker(4712)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await state.set_tracker(integration, 4711, read_to="yesterday", sent="all of them")
    await state.set_tracker(integration, 4712, read_to=NOW_S + 30 * DAY, sent=[None, True, "x"])
    result = await pull(integration, initial_lookback_days=1)
    assert result["observations_sent"] == 1
    assert reads(api, 4712)[0][1] == NOW_S - DAY  # read again from the lookback


# Clipped and refused windows

@pytest.mark.asyncio
async def test_a_clipped_response_is_continued_from_its_last_point(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S - 2 * HOUR + 30 * MINUTE)
    for minutes in range(110, 0, -10):  # 11 points
        api.add_point(4711, NOW_S - minutes * MINUTE)
    api.limit["4711"] = 4

    result = await pull(integration)

    assert len(sent_times(sent)) == 11 and len(set(sent_times(sent))) == 11
    starts = [start for _, start, _ in reads(api, 4711)]
    assert starts[0] == NOW_S - 2 * HOUR and starts[1] == NOW_S - 80 * MINUTE  # the first answer's last point
    assert result["clipped_reads"] >= 3 and result["dropped"]["already_sent"] >= 3


@pytest.mark.asyncio
async def test_a_clipped_response_whose_last_point_is_at_the_windows_start_doesnt_loop(api, state, sent, integration):
    api.add_tracker(4711)
    start = NOW_S - 40 * MINUTE
    await read_up_to(state, integration, 4711, at=start + 30 * MINUTE)
    api.add_point(4711, start)
    api.add_point(4711, start, lat=-25.8)  # two points in the same second
    api.add_point(4711, start + 60)
    api.limit["4711"] = 1

    await pull(integration)

    starts = [s for _, s, _ in reads(api, 4711)]
    assert starts[:2] == [start, start + 1]
    assert sent_times(sent).count(iso(start)) == 1


@pytest.mark.asyncio
async def test_a_tracker_clipped_again_and_again_carries_on_next_run(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_tracker(4712)
    for minutes in range(1, 6 * 24 * 60, 30):
        api.add_point(4711, NOW_S - minutes * MINUTE)
    api.limit["4711"] = 2
    result = await pull(integration)
    assert len(reads(api, 4711)) == handlers.READS_PER_TRACKER_PER_RUN
    assert result["trackers_behind"] == 1 and reads(api, 4712)
    read_to = state.tracker(integration, 4711)["read_to"]
    await pull(integration)
    assert reads(api, 4711)[handlers.READS_PER_TRACKER_PER_RUN][1] == read_to - handlers.READ_OVERLAP_SECONDS


@pytest.mark.asyncio
async def test_a_window_itrack_calls_too_long_is_read_in_halves(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 20 * HOUR)
    api.max_window = 6 * HOUR
    result = await pull(integration, initial_lookback_days=1)
    assert sent_times(sent) == [iso(NOW_S - 20 * HOUR)]
    assert result["shortened_windows"] == 2 and state.tracker(integration, 4711)["read_to"] == NOW_S
    assert all(end - start <= 6 * HOUR for _, start, end in reads(api, 4711)[2:])


@pytest.mark.asyncio
async def test_a_short_window_itrack_calls_too_long_is_halved_from_its_own_span(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S - 2 * HOUR)  # a 2.5-hour window
    api.max_window = 2 * HOUR
    result = await pull(integration)
    spans = [end - start for _, start, end in reads(api, 4711)]
    assert spans[:2] == [150 * MINUTE, 75 * MINUTE] and result["shortened_windows"] == 1


@pytest.mark.asyncio
async def test_a_clipped_answer_without_a_readable_point_doesnt_move_past_the_window(api, state, sent, integration):
    """Review finding 4: the rest of the window was skipped silently."""
    api.add_tracker(4711)
    api.add_tracker(4712)
    await read_up_to(state, integration, 4711, 4712)
    api.fail(4711, httpx.Response(200, json={"success": True, "list": [{"get_time": None}], "limit_exceeded": True}))
    result = await pull(integration)
    assert result["trackers_skipped"] == 1
    spans = [end - start for _, start, end in reads(api, 4711)]
    assert spans == [40 * MINUTE]  # already under the shortest window: failed, read_to kept
    assert state.tracker(integration, 4711)["read_to"] == NOW_S - 10 * MINUTE


@pytest.mark.asyncio
async def test_a_window_too_long_even_at_an_hour_fails_the_tracker(api, state, sent, warnings, integration):
    api.add_tracker(4711)
    api.add_tracker(4712)
    api.add_point(4712, NOW_S - 5 * MINUTE)
    api.fail(4711, 211)
    result = await pull(integration, initial_lookback_days=1)
    assert result["trackers_skipped"] == 1 and sent_times(sent, "4712")


# One tracker, one point never stops the rest

@pytest.mark.asyncio
async def test_a_tracker_itrack_refuses_is_skipped_and_reported_once_a_day(api, state, sent, warnings, integration):
    api.add_tracker(4711, label="Truck 12")
    api.add_tracker(4712)
    api.add_point(4712, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711, 4712)
    api.fail(4711, 208)

    await pull(integration)
    assert sent_times(sent, "4712") and titles(warnings) == ["1 tracker can't be pulled"]
    assert warnings.call_args.kwargs["data"]["trackers"][0]["tracker"] == "Truck 12"

    api.now += 10 * MINUTE
    await pull(integration)
    assert len(warnings.call_args_list) == 1  # reported at most once per 24 hours


@pytest.mark.asyncio
async def test_a_tracker_whose_tariff_ended_isnt_read(api, state, sent, warnings, integration):
    api.add_tracker(4711)
    api.add_tracker(4712, blocked=True)
    result = await pull(integration, initial_lookback_days=1)
    assert not reads(api, 4712) and result["trackers_blocked"] == 1 and result["trackers"] == 1
    assert not warnings.called


@pytest.mark.asyncio
async def test_clone_trackers_are_read_like_any_other(api, state, sent, integration):
    api.add_tracker(4713, clone=True)
    api.add_point(4713, NOW_S - 5 * MINUTE)
    result = await pull(integration, initial_lookback_days=1)
    assert observations(sent)[0]["source"] == "4713" and result["clone_trackers"] == 1


@pytest.mark.asyncio
async def test_a_tracker_listed_twice_is_read_once(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await pull(integration, initial_lookback_days=1)
    assert len(reads(api, 4711)) == 1 and len(sent_times(sent)) == 1


@pytest.mark.asyncio
async def test_a_slow_tracker_times_out_and_the_run_carries_on(api, state, sent, warnings, integration):
    api.add_tracker(4711)
    api.add_tracker(4712)
    api.add_point(4712, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711, 4712)
    api.fail(4711, httpx.ReadTimeout("slow"))
    result = await pull(integration)
    assert len(reads(api, 4711)) == 3  # retried within the run
    assert result["trackers_skipped"] == 1 and sent_times(sent, "4712")


@pytest.mark.asyncio
async def test_a_tracker_failing_run_after_run_moves_to_the_daily_report(api, state, sent, warnings, integration):
    api.add_tracker(4711)
    api.add_tracker(4712)
    await read_up_to(state, integration, 4711, 4712)
    api.fail(4711, 7)
    for _ in range(handlers.FAILED_RUNS_BEFORE_DAILY_REPORT + 1):
        await pull(integration)
        api.now += 10 * MINUTE
    assert titles(warnings)[-1] == "1 tracker can't be pulled"
    assert state.tracker(integration, 4711)["failures"] == handlers.FAILED_RUNS_BEFORE_DAILY_REPORT + 1

    api.fail(4711, None)
    await pull(integration)
    assert "failures" not in state.tracker(integration, 4711)


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", [
    {"lat": None}, {"get_time": None}, {"lat": 95}, {"lat": 0, "lng": 0}, {"lng": 200},
])
async def test_a_bad_point_is_skipped_not_the_trackers_window(api, state, sent, warnings, integration, problem):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S - 20 * MINUTE)
    for minutes in range(1, 11):
        point = api.add_point(4711, NOW_S - minutes * MINUTE)
    point.update(problem)
    result = await pull(integration)
    assert len(sent_times(sent)) == 9
    assert result["unreadable_points"] + sum(result["dropped"].values()) == 1


@pytest.mark.asyncio
async def test_unreadable_points_are_reported_at_most_once_a_day(api, state, sent, warnings, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711)
    api.add_point(4711, NOW_S - 5 * MINUTE, lat=None)
    await pull(integration)
    api.now += 10 * MINUTE
    await pull(integration)
    assert titles(warnings) == ["iTrack sent 1 point v2 couldn't read; they were skipped, and the rest of each "
                                "tracker's points were sent"]


@pytest.mark.asyncio
async def test_a_batch_gundi_refuses_is_split_until_the_refused_point_is_found(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S - 60 * MINUTE)
    for second in range(50):
        api.add_point(4711, NOW_S - 50 * MINUTE + second)
    bad = iso(NOW_S - 50 * MINUTE + 17)

    async def gundi(observations, integration_id):
        if any(o["recorded_at"] == bad for o in observations):
            raise gundi_error(422)
        return {}
    sent.side_effect = gundi

    result = await pull(integration)

    accepted = [o["recorded_at"] for call in sent.call_args_list if not any(
        o["recorded_at"] == bad for o in call.kwargs["observations"]) for o in call.kwargs["observations"]]
    assert len(accepted) == 49 and result["observations_sent"] == 49 and result["observations_rejected"] == 1
    assert state.tracker(integration, 4711)["read_to"] == NOW_S


@pytest.mark.asyncio
async def test_if_gundi_refuses_every_point_the_run_ends_in_an_error_and_nothing_moves(api, state, sent,
                                                                                      integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    api.add_point(4711, NOW_S - 4 * MINUTE)
    sent.side_effect = gundi_error(400)

    with pytest.raises(IntegrationError) as raised:
        await pull(integration)

    assert "Gundi refused the points of every tracker" in str(raised.value)
    saved = state.tracker(integration, 4711)
    assert (saved["read_to"], saved["sent"], saved["failures"]) == (NOW_S - 10 * MINUTE, [], 1)


@pytest.mark.asyncio
async def test_a_lone_point_gundi_refuses_isnt_skipped_when_gundi_refuses_everything(api, state, sent, integration):
    """A parked tracker sends one point a run: when Gundi refuses everything, that point must be sent again later,
    not marked sent (review finding 1)."""
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711)
    sent.side_effect = gundi_error(422)

    with pytest.raises(IntegrationError):
        await pull(integration)
    assert state.tracker(integration, 4711)["sent"] == []

    sent.side_effect = None  # Gundi fixed
    api.now += 10 * MINUTE
    await pull(integration)
    assert sent_times(sent)[-1] == iso(NOW_S - 5 * MINUTE)


@pytest.mark.asyncio
async def test_a_clipped_unreadable_window_is_read_in_halves(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 20 * HOUR)
    clipped = {"success": True, "list": [{"get_time": None}], "limit_exceeded": True}
    api.fail(4711, httpx.Response(200, json=clipped), None)
    result = await pull(integration, initial_lookback_days=1)
    assert sent_times(sent) == [iso(NOW_S - 20 * HOUR)] and result["shortened_windows"] == 1
    assert state.tracker(integration, 4711)["read_to"] == NOW_S


@pytest.mark.asyncio
async def test_a_tracker_whose_refusals_outlast_the_split_budget_fails_alone(api, state, sent, integration):
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
    await read_up_to(state, integration, 4711, 4712, at=NOW_S - 60 * MINUTE)
    for second in range(40):
        api.add_point(4711, NOW_S - 50 * MINUTE + second)
    api.add_point(4712, NOW_S - 5 * MINUTE)

    async def gundi(observations, integration_id):
        if observations[0]["source"] == "4711" and len(observations) > 1:
            raise gundi_error(422)
        return {}
    sent.side_effect = gundi

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 4)
        result = await pull(integration)

    assert result["trackers_skipped"] == 1 and sent_times(sent, "4712")


def refuse_point(at):
    """Gundi refusing the observation recorded at `at` (epoch s) whenever it is sent, and accepting the rest."""
    async def gundi(observations, integration_id):
        if any(o["recorded_at"] == iso(at) for o in observations):
            raise gundi_error(422)
        return {}
    return gundi


@pytest.mark.asyncio
@pytest.mark.parametrize("order", [(4711, 4712), (4712, 4711)])
async def test_a_lone_refused_point_isnt_skipped_because_another_tracker_was_accepted(api, state, sent, integration,
                                                                                     order):
    """Chris's review of PR #1 (P2): another tracker's accepted points are no proof the refusal is about this point,
    and the outcome must not depend on which tracker runs first."""
    bad = NOW_S - 5 * MINUTE
    for tracker_id in order:
        api.add_tracker(tracker_id)
    api.add_point(4711, NOW_S - 4 * MINUTE)
    api.add_point(4712, bad)
    await read_up_to(state, integration, 4711, 4712)
    sent.side_effect = refuse_point(bad)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(handlers, "TRACKER_CONCURRENCY", 1)
        result = await pull(integration)

    assert result["observations_rejected"] == 0 and result["trackers_skipped"] == 1
    saved = state.tracker(integration, 4712)
    assert (saved["sent"], saved["read_to"], saved["failures"]) == ([], NOW_S - 10 * MINUTE, 1)
    assert saved["refused"] == {"at": bad, "runs": 1}


@pytest.mark.asyncio
async def test_a_lone_refused_point_is_skipped_after_enough_runs_in_which_gundi_accepts_others(api, state, sent,
                                                                                            integration):
    """A parked tracker isn't held back for good: its one point is skipped on the run that brings its refusals to
    LONE_REFUSAL_RUNS_BEFORE_SKIP, as Gundi accepts other points in it."""
    bad = NOW_S - 5 * MINUTE
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
    api.add_point(4712, bad)
    await read_up_to(state, integration, 4711, 4712)
    sent.side_effect = refuse_point(bad)

    for run in range(1, handlers.LONE_REFUSAL_RUNS_BEFORE_SKIP + 1):
        api.add_point(4711, api.now - MINUTE)  # Gundi accepts something every run
        result = await pull(integration)
        saved = state.tracker(integration, 4712)
        if run < handlers.LONE_REFUSAL_RUNS_BEFORE_SKIP:
            assert saved["sent"] == [] and saved["refused"] == {"at": bad, "runs": run}
            assert result["observations_rejected"] == 0
        api.now += 10 * MINUTE

    assert result["observations_rejected"] == 1
    assert bad in saved["sent"] and saved["read_to"] > bad
    assert not {"refused", "failures"} & set(saved)


@pytest.mark.asyncio
async def test_a_lone_refused_point_is_skipped_when_gundi_accepts_its_trackers_next_point(api, state, sent,
                                                                                      integration):
    bad = NOW_S - 5 * MINUTE
    api.add_tracker(4712)
    api.add_point(4712, bad)
    await read_up_to(state, integration, 4712)
    sent.side_effect = refuse_point(bad)
    with pytest.raises(IntegrationError):
        await pull(integration)
    assert state.tracker(integration, 4712)["refused"]["runs"] == 1

    api.now += 10 * MINUTE
    api.add_point(4712, api.now - MINUTE)  # sent in the same batch: Gundi accepts it and refuses the other
    result = await pull(integration)

    saved = state.tracker(integration, 4712)
    assert result["observations_rejected"] == 1 and result["observations_sent"] == 1
    assert bad in saved["sent"] and "refused" not in saved


@pytest.mark.asyncio
async def test_a_lone_refused_point_isnt_skipped_while_gundi_accepts_nothing(api, state, sent, integration):
    bad = NOW_S - 5 * MINUTE
    api.add_tracker(4712)
    api.add_point(4712, bad)
    await read_up_to(state, integration, 4712)
    sent.side_effect = refuse_point(bad)

    for _ in range(handlers.LONE_REFUSAL_RUNS_BEFORE_SKIP + 2):
        with pytest.raises(IntegrationError):
            await pull(integration)
        api.now += 10 * MINUTE

    saved = state.tracker(integration, 4712)
    assert saved["sent"] == [] and saved["read_to"] == NOW_S - 10 * MINUTE

    sent.reset_mock(side_effect=True)  # Gundi takes it after all
    sent.return_value = {}
    await pull(integration)
    saved = state.tracker(integration, 4712)
    assert sent_times(sent) == [iso(bad)] and saved["read_to"] > bad and "refused" not in saved


@pytest.mark.asyncio
@pytest.mark.parametrize("damaged", [None, "x", {"at": "x", "runs": 9}, {"runs": True}, {"at": None, "runs": -3}])
async def test_a_damaged_refusal_count_starts_again(api, state, sent, integration, damaged):
    bad = NOW_S - 5 * MINUTE
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
    api.add_point(4711, NOW_S - 4 * MINUTE)
    api.add_point(4712, bad)
    await read_up_to(state, integration, 4711, 4712)
    await state.set_tracker(integration, 4712, read_to=NOW_S - 10 * MINUTE, sent=[], refused=damaged)
    sent.side_effect = refuse_point(bad)

    result = await pull(integration)

    assert result["observations_rejected"] == 0
    assert state.tracker(integration, 4712)["refused"] == {"at": bad, "runs": 1}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 422])
async def test_a_gundi_login_failure_isnt_taken_for_a_refusal(api, state, sent, integration, status):
    """Gundi's token endpoint answers a failed login with its own status: that's no verdict on the points, so none
    is skipped, even a lone one after another tracker's were accepted."""
    for tracker_id in (4711, 4712):
        api.add_tracker(tracker_id)
    api.add_point(4711, NOW_S - 4 * MINUTE)
    api.add_point(4712, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711, 4712)
    await state.set_tracker(integration, 4712, read_to=NOW_S - 10 * MINUTE, sent=[],
                            refused={"at": NOW_S - 5 * MINUTE, "runs": handlers.LONE_REFUSAL_RUNS_BEFORE_SKIP})

    async def gundi(observations, integration_id):
        if observations[0]["source"] == "4712":
            raise AuthenticationError("Keycloak said no", status_code=status)
        return {}
    sent.side_effect = gundi

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(handlers, "TRACKER_CONCURRENCY", 1)
        with pytest.raises(AuthenticationError):
            await pull(integration)

    assert state.tracker(integration, 4712)["sent"] == []


@pytest.mark.asyncio
async def test_one_tracker_gundi_refuses_fails_alone_and_the_next_run_starts_after_it(api, state, sent, warnings,
                                                                                    integration):
    """Review finding 3: the refusal used to end the run, and the next run started with the same tracker."""
    for tracker_id in (4711, 4712, 4713):
        api.add_tracker(tracker_id)
        api.add_point(tracker_id, NOW_S - 5 * MINUTE)
        api.add_point(tracker_id, NOW_S - 4 * MINUTE)
    await read_up_to(state, integration, 4711, 4712, 4713)

    async def gundi(observations, integration_id):
        if observations[0]["source"] == "4711":
            raise gundi_error(400)
        return {}
    sent.side_effect = gundi

    result = await pull(integration)

    assert result["trackers_skipped"] == 1 and result["observations_sent"] == 4
    assert state.get(integration, handlers.RESUME_SOURCE_ID) == {"tracker": None}
    assert state.tracker(integration, 4711)["sent"] == []
    assert any(title.startswith("Could not read 1 tracker this run") for title in titles(warnings))


@pytest.mark.asyncio
async def test_gundi_unavailable_ends_the_run_keeping_what_it_accepted(api, state, sent, integration):
    api.add_tracker(4711)
    await read_up_to(state, integration, 4711, at=NOW_S - DAY)
    for minutes in range(1, 302):
        api.add_point(4711, NOW_S - minutes * MINUTE)
    sent.side_effect = [{}, gundi_error(503)]

    with pytest.raises(GundiAPIError):
        await pull(integration)

    saved = state.tracker(integration, 4711)
    assert len(saved["sent"]) == handlers.OBSERVATIONS_BATCH_SIZE and saved["read_to"] == NOW_S - DAY


# Runs don't overlap, and a long run continues next time

@pytest.mark.asyncio
async def test_a_run_skips_while_the_previous_one_is_still_running(api, state, sent, integration):
    await state.set_if_absent(str(integration.id), "pull_observations", ttl_seconds=600,
                              source_id=handlers.RUN_LOCK_SOURCE_ID)
    result = await pull(integration)
    assert result == {"skipped": "A previous pull for this integration is still running."}
    assert not api.requests


@pytest.mark.asyncio
async def test_the_lock_is_released_after_a_run_even_a_failed_one(api, state, sent, integration):
    api.fail("tracker/list", httpx.Response(200, text="nope"))
    with pytest.raises(IntegrationError):
        await pull(integration)
    assert state.get(integration, handlers.RUN_LOCK_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_run_that_nears_its_limit_stops_and_the_next_carries_on(api, state, sent, integration):
    for tracker_id in range(4701, 4711):
        api.add_tracker(tracker_id)
        api.add_point(tracker_id, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, *range(4701, 4711))
    api.time_runs_out_after = "4702"
    # Past the time to start iTrack calls, not yet past the time to send to Gundi.
    api.clock_jumps_to = handlers.settings.MAX_ACTION_EXECUTION_TIME - (
        handlers.STOP_CALLING_BEFORE_LIMIT_SECONDS + handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS) / 2

    result = await pull(integration)
    assert result["trackers_left_for_next_run"] > 0
    first_run = {o["source"] for o in observations(sent)}
    assert first_run and len(first_run) < 10

    api.clock = 0.0
    api.time_runs_out_after = None
    api.now += 10 * MINUTE
    sent.reset_mock()
    await pull(integration)
    second_run = {o["source"] for o in observations(sent)}
    assert first_run | second_run == {str(t) for t in range(4701, 4711)} and not first_run & second_run


@pytest.mark.asyncio
async def test_a_send_that_comes_too_late_is_left_for_the_next_run(api, state, sent, integration):
    api.add_tracker(4711)
    api.add_point(4711, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 4711)
    api.time_runs_out_after = "4711"
    api.clock_jumps_to = handlers.settings.MAX_ACTION_EXECUTION_TIME
    result = await pull(integration)
    assert not sent.called and result["trackers_left_for_next_run"] == 1
    assert state.tracker(integration, 4711)["read_to"] == NOW_S - 10 * MINUTE


# Secrets never reach a log

@pytest.mark.asyncio
async def test_the_password_and_session_hash_never_reach_a_log(api, state, sent, warnings, integration, caplog):
    caplog.set_level(logging.DEBUG)
    api.add_tracker(4711)
    api.add_tracker(4712)
    api.add_point(4711, NOW_S - 5 * MINUTE, lat=None)  # an unreadable point, which v1 logged with its request
    api.fail(4712, 7)
    await read_up_to(state, integration, 4711, 4712)

    await pull(integration)

    logged = caplog.text + str(warnings.call_args_list)
    assert PASSWORD not in logged and api.hashes_issued
    assert not [h for h in api.hashes_issued if h in logged]
    # httpx's request lines are kept, without a query string.
    assert "HTTP Request: POST https://itrack.example.test/track/read" in caplog.text
    # No state holds the session either: each run logs in afresh.
    assert not [h for h in api.hashes_issued if h in str(state.values)]


def test_a_request_line_with_a_query_string_is_logged_without_it():
    record = logging.LogRecord("httpx", logging.INFO, __file__, 1, 'HTTP Request: %s %s "%s"',
                               ("POST", httpx.URL("https://itrack.example.test/user/settings/read?hash=SECRET"),
                                "HTTP/1.1 200 OK"), None)
    assert handlers.DropQueryStrings().filter(record)
    assert "SECRET" not in record.getMessage() and "/user/settings/read" in record.getMessage()


def test_a_record_that_still_holds_a_query_isnt_logged():
    record = logging.LogRecord("httpx", logging.INFO, __file__, 1, "GET https://x.test/a?hash=SECRET", (), None)
    assert not handlers.DropQueryStrings().filter(record)
