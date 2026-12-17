"""iTrack actions: check the credentials, and pull every tracker's points into Gundi.

Built to cdip-integrations/itrack/plan.md and itrack_v2_migration.feature. The run machinery (per-tracker progress,
bounded concurrency, the run lock and deadlines, the three-warning report) follows the iTrackLive connector; the pause,
the final status, future points, refused Gundi batches and the log filter follow Wells Fargo's.

How a tracker is read (plan.md section 0, "Window and late points"):
  - from the end of its last complete read less READ_OVERLAP_SECONDS, as v1 read from its previous run's start less
    30 min: Navixy selects points by GPS time, so the overlap is what catches a point uploaded late;
  - each tracker keeps the GPS times it sent within the overlap, so the overlap sends nothing twice;
  - a new tracker is read from initial_lookback_days back, and no tracker further back than MAX_LOOKBACK_DAYS;
  - in windows of at most WINDOW_SECONDS, each sent and saved before the next is read.
"""
import asyncio
import functools
import logging
import re
import time
from collections import deque
from datetime import datetime, timezone
from typing import Dict, List, NamedTuple, Optional, Set, Tuple
from urllib.parse import urlparse, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import httpx
import pydantic
import stamina
from gundi_client_v2.errors import AuthenticationError
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, ephemeral_run, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.url_policy import validate_outbound_url
from app.services.utils import find_config_for_action

from . import client
from .client import (
    ITrackApiError,
    ITrackAuthError,
    ITrackBadResponse,
    ITrackConnectionError,
    ITrackError,
    ITrackRateLimited,
    ITrackRequestRejected,
    ITrackSessionEnded,
    ITrackTrackerRefused,
    ITrackWindowTooLong,
    Point,
    Session,
    Tracker,
)
from .configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)


def _without_query(value):
    """A URL without its query string and fragment; any other value as it is."""
    if isinstance(value, httpx.URL):
        return value.copy_with(query=None, fragment=None)
    if isinstance(value, str) and "://" in value and ("?" in value or "#" in value):
        parts = urlsplit(value)
        return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
    return value


URL_WITH_QUERY = re.compile(r"://\S*\?")


class DropQueryStrings(logging.Filter):
    """Logs request URLs without their query strings, and drops a record it can't make safe (as Wells Fargo).

    No request this connector makes has a query string: the session hash travels in the Authorization header. httpx
    logs every request's URL at INFO, the template's default level, so this is a second guard should a query (v1 put
    the hash in one) ever be added. A record whose message still holds a URL with a query, or that can't be
    formatted, is not logged at all.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            if isinstance(record.args, tuple):
                record.args = tuple(_without_query(arg) for arg in record.args)
            elif isinstance(record.args, dict):
                record.args = {key: _without_query(value) for key, value in record.args.items()}
            message = record.getMessage()
        except Exception:
            return False
        return not URL_WITH_QUERY.search(message)


# On the logger httpx logs requests through, so it applies whatever handlers the runner configures.
if not any(isinstance(existing, DropQueryStrings) for existing in logging.getLogger("httpx").filters):
    logging.getLogger("httpx").addFilter(DropQueryStrings())

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
# State kept under the pull action, each under its own source_id:
#   "tracker:<id>"            {"read_to": <epoch s up to which the tracker was read and its points answered>,
#                             "sent": [<epoch s of points sent at or after read_to - READ_OVERLAP_SECONDS>]} and,
#                             while the tracker fails, "failures": <runs in a row>, "failing_since": <epoch s>,
#                             "last_error": <text>, and while Gundi refuses its one new point on its own,
#                             "refused": {"at": <epoch s of the point>, "runs": <runs it was refused in>}
#   RUN_LOCK_SOURCE_ID        held while a pull runs, so a slow run is never overlapped by the next one
#   RESUME_SOURCE_ID          {"tracker": <id>}: the first tracker a run didn't finish
#   PAUSE_SOURCE_ID           {"until": <epoch s>, "reason": <text>}: no run calls iTrack before then
#   "__reported__:<problem>:<id>"  set for REPORT_EVERY_SECONDS once a tracker is reported
#   UNREADABLE_REPORT_SOURCE_ID  {"at": <epoch s>, "count": n}: the last report of unreadable points
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
RESUME_SOURCE_ID = "__pull_observations_resume__"
PAUSE_SOURCE_ID = "__pause__"
REPORTED_SOURCE_ID = "__reported__"
UNREADABLE_REPORT_SOURCE_ID = "__unreadable_data_report__"

SECONDS_PER_DAY = 24 * 3600
# A tracker is read from the end of its last complete read less this (v1's 30 min overlap), so a point uploaded up
# to this late is still sent. How late points arrive is to measure in dev (plan.md section 0).
READ_OVERLAP_SECONDS = 30 * 60
# No tracker is read further back than this, as v1 (its window never started more than 7 days back).
MAX_LOOKBACK_DAYS = 7
# Points are read at most this much at a time, so a backlog is never one huge request (v1 asked for up to 7 days at
# once). A tracker iTrack answers "time span too big" (211) for is read in halves, down to MIN_WINDOW_SECONDS.
WINDOW_SECONDS = SECONDS_PER_DAY
MIN_WINDOW_SECONDS = 3600
# At most this many track/read requests per tracker a run, so one tracker's backlog, or a response clipped again and
# again, never holds up the others: it carries on next run. A full lookback in whole windows is 7 reads.
READS_PER_TRACKER_PER_RUN = 20
# A point dated further ahead than this (a tracker clock or time-zone error) is skipped and counted (as Wells Fargo).
FUTURE_TOLERANCE_SECONDS = 5 * 60
# How far past now a saved read_to may be and still be used (capped at now): only one further out is damaged.
CLOCK_TOLERANCE_SECONDS = 3600

TRACKER_CONCURRENCY = 4  # Navixy allows 50 requests a second per user and IP (plan.md section 0, "Rate limits")
OBSERVATIONS_BATCH_SIZE = 200

# Retries within a run, for failures that may pass: iTrack unreachable or slow, or a server error. Never for rate
# limiting, which pauses the connection instead.
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

# After rate limiting or a refused login, no run calls iTrack for this long (as Wells Fargo). It also keeps a wrong
# password from locking the account.
PAUSE_SECONDS = 15 * 60
# A saved pause ending further ahead than this is damaged, and ignored, so it can't pause the connection for good.
PAUSE_CLOCK_TOLERANCE_SECONDS = 60

# The activity log (the portal's Logs tab) gets at most three warnings a run, whatever the number of trackers or
# points (plan.md section 0, "Logging budget"): the trackers that failed this run, those that can't be pulled, and
# points that couldn't be read. A tracker failing on an error that may pass is listed in its run's warning for this
# many runs in a row; after that it is reported as one that can't be pulled, at most once every REPORT_EVERY_SECONDS.
FAILED_RUNS_BEFORE_DAILY_REPORT = 3
REPORT_EVERY_SECONDS = 24 * 3600
# Unreadable points are reported once every REPORT_EVERY_SECONDS, or sooner when a run finds this many times as many
# as the last report did.
UNREADABLE_REPORT_JUMP = 10
REPORT_TIMEOUT_SECONDS = 20
REPORT_STATE_TIMEOUT_SECONDS = 5
CANCELLED_REPORT_TIMEOUT_SECONDS = 10

# No batch is sent to Gundi later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME): room for the Gundi
# retry loop (its timeout plus its longest wait; see app/services/gundi.py), the end-of-run report and the saves. The
# runner's clock starts before the handler does (the activity logger first publishes the run's start, which may take
# up to its 20 s timeout), so that much more is kept in hand. As iTrackLive.
ACTION_START_ALLOWANCE_SECONDS = 20
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30)
# No iTrack call is started later than this before the runner's limit.
STOP_CALLING_BEFORE_LIMIT_SECONDS = STOP_SENDING_BEFORE_LIMIT_SECONDS + 30
# A send to Gundi still in flight this long before the runner's limit is cut off (its points are sent again next run).
SEND_HARD_STOP_BEFORE_LIMIT_SECONDS = REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's lock never expires
# and a run never releases a lock a later run has taken. It expires before the next scheduled run (every 600 s).
RUN_LOCK_TTL_MARGIN_SECONDS = 30
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Gundi statuses that reject the observations sent rather than the integration. A rejected request is split in
# halves and sent again, so only the observations Gundi refuses are rejected. One refused on its own is skipped and
# counted when Gundi accepted others of its batch (a batch holds one tracker's points). When Gundi refuses every point
# of a batch, the fault may be Gundi's, so nothing is skipped: the tracker fails this run and its points are sent
# again. A failed login to Gundi (its token endpoint) is never a refusal, whatever its status.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
# A tracker's only new point that Gundi refuses on its own is skipped once it has been refused in this many runs, the
# last one a run in which Gundi accepted other points, so a parked tracker isn't held back for good. Until then the
# tracker fails, and the point is sent again; with the tracker's next point, in the same batch, Gundi's answer shows
# whether the refusal is about the point. Other trackers' points accepted earlier never skip it on their own: a
# problem with one tracker's observations would then lose its points one run at a time.
LONE_REFUSAL_RUNS_BEFORE_SKIP = 3
GUNDI_SPLIT_REQUESTS_PER_RUN = 50

# Why a point is not sent, as counted in the run's result.
ZERO_POSITION, OUT_OF_RANGE, ALREADY_SENT, DUPLICATE, IN_THE_FUTURE = (
    "zero_position", "out_of_range", "already_sent", "duplicate", "in_the_future")
# Why a tracker can't be pulled, in the daily report.
BLOCKED, UNKNOWN, KEEPS_FAILING = "blocked", "unknown", "keeps_failing"
# Where a tracker's failure came from, to name the cause when every tracker a run reached failed.
FROM_ITRACK, REFUSED_BY_ITRACK, ITRACK_UNREACHABLE, REJECTED_BY_GUNDI, SESSION_REFUSED = (
    "itrack", "refused", "unreachable", "gundi", "session")

# Pub/Sub redelivers a run that fails with a retryable error (retry_policies.py). An answer that will be the same next
# time (a refused session, an unreadable response) is given this status, so it isn't repeated 5 times a tick, with a
# login each time; the next tick tries again anyway (plan.md section 0, "Errors vs warnings").
FINAL_STATUS = 400


def _clock() -> float:
    return time.monotonic()


def _now() -> float:
    return time.time()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, kept: float):
    """Logged once per process for each limit, not on every run: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand for slow "
                   "calls; keeping %.0f s instead.", limit, STOP_CALLING_BEFORE_LIMIT_SECONDS, kept)


def _deadlines(started_at: float) -> Tuple[float, float, float]:
    """When a run stops starting iTrack calls, when it stops sending to Gundi, and when it cuts off a send."""
    limit = settings.MAX_ACTION_EXECUTION_TIME
    scale = min(1.0, limit / 2 / STOP_CALLING_BEFORE_LIMIT_SECONDS)
    if scale < 1:
        _warn_short_limit(limit, STOP_CALLING_BEFORE_LIMIT_SECONDS * scale)
    return (started_at + limit - STOP_CALLING_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - STOP_SENDING_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - SEND_HARD_STOP_BEFORE_LIMIT_SECONDS * scale)


# Settings

class Credentials(NamedTuple):
    base_url: str
    login: str
    password: pydantic.SecretStr  # unwrapped only for the login call, so a repr or traceback shows it masked


def _base_url(endpoint: Optional[str]) -> str:
    """The iTrack API root, from the Connection URL in the Authentication settings, checked before any request.

    Not the connection's base URL: the portal shows no field for it for this type.
    """
    base_url = (endpoint or "").strip() or DEFAULT_ENDPOINT
    check = "check the Connection URL in the connection's Authentication settings."
    if "@" in base_url:
        # A user name or password (user:pass@host): the credentials go in the Login and Password fields. Checked on
        # the whole text, first: urlparse misses them when the password holds "#", "/" or "?", and an API root has
        # no other use for "@" (as iTrackLive and Wells Fargo). The message doesn't repeat them.
        raise IntegrationConfigurationError(
            f"The iTrack API URL must not contain a user name or password: set those in the Login and Password "
            f"fields, and {check}")
    parsed = urlparse(base_url)
    # The login sends the password, and every request the session, so plain http is refused (v1 used http).
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise IntegrationConfigurationError(
            f"The iTrack API URL must be a full URL starting with https:// (for example {DEFAULT_ENDPOINT}): {check}")
    if parsed.query or parsed.fragment:
        # Request paths are appended to it, so they would land after the query string.
        raise IntegrationConfigurationError(
            f"The iTrack API URL must be the API root, without a ?query or #fragment: {check}")
    try:
        port_ok = parsed.port is None or parsed.port > 0  # parsed.port raises on a port that isn't a number
        httpx.URL(base_url)
    except (ValueError, httpx.InvalidURL):
        port_ok = False
    if not port_ok or not parsed.hostname or any(char.isspace() for char in parsed.hostname):
        # Otherwise httpx refuses it at the first request, as an error no connection test would explain.
        raise IntegrationConfigurationError(f"The iTrack API URL has an invalid host or port: {check}")
    return base_url


def _get_credentials(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> Credentials:
    """The API root, login and password for an integration, from its Authentication settings."""
    if auth_config is None:
        stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
        if not stored:
            raise IntegrationConfigurationError(
                "The connection has no iTrack credentials: set the login and password in its Authentication "
                "settings.")
        try:
            auth_config = AuthenticateConfig.parse_obj(stored.data)
        except pydantic.ValidationError as e:
            # Name the fields only: the error text can echo the values, the password included.
            fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
            raise IntegrationConfigurationError(
                f"The connection's Authentication settings are invalid ({', '.join(fields)}): "
                "correct them in its Authentication settings.") from None
    return Credentials(base_url=_base_url(auth_config.endpoint), login=auth_config.login,
                       password=auth_config.password)


# Errors

def _as_integration_error(error: ITrackError) -> IntegrationError:
    """The template's error type for a client error, so the portal shows the right category and Pub/Sub redelivers
    only what may pass."""
    if isinstance(error, ITrackConnectionError):
        if error.invalid_url:
            return IntegrationConfigurationError(
                "The iTrack API URL can't be used: check the Connection URL in the connection's Authentication "
                "settings.")
        return IntegrationConnectionError(str(error))
    if isinstance(error, ITrackRateLimited):
        return IntegrationRateLimitError(str(error), status_code=429)
    if isinstance(error, ITrackAuthError):
        return IntegrationAuthError(str(error), status_code=FINAL_STATUS)
    if isinstance(error, ITrackSessionEnded):
        # Raised only after a login this run (every run logs in), so iTrack refused the session it had just given.
        return IntegrationBadResponseError(
            f"{error} The session iTrack gave at login was refused; if this repeats, iTrack may not accept the "
            "session in the Authorization header.", status_code=FINAL_STATUS)
    if isinstance(error, ITrackRequestRejected) or _is_server_error(error):
        # A server error may pass, so its status is kept and Pub/Sub redelivers it; a 4xx is final.
        return IntegrationBadResponseError(str(error), status_code=error.status_code)
    if isinstance(error, (ITrackApiError, ITrackBadResponse)):
        return IntegrationBadResponseError(str(error), status_code=FINAL_STATUS)
    return IntegrationError(str(error))


def _is_server_error(error: Exception) -> bool:
    """An HTTP 5xx, whether or not iTrack put a Navixy status in the body (code 1, "Database error", say)."""
    return (type(error) in (ITrackRequestRejected, ITrackApiError)
            and isinstance(error.status_code, int) and error.status_code >= 500)


def _is_retryable(error: Exception) -> bool:
    if isinstance(error, ITrackConnectionError):
        return not error.invalid_url  # a bad URL would fail the same way every time
    return _is_server_error(error)


def _is_systemic(error: ITrackError) -> bool:
    """Whether a failure affects every tracker, so the run stops rather than skipping one tracker."""
    if isinstance(error, (ITrackRateLimited, ITrackAuthError)):
        return True
    return isinstance(error, ITrackConnectionError) and (error.unreachable or error.invalid_url)


async def _with_retries(func, *args, **kwargs):
    async for attempt in stamina.retry_context(on=_is_retryable, attempts=RETRY_ATTEMPTS,
                                               timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
        with attempt:
            return await func(*args, **kwargs)


# Authentication

async def _check_draft_connection_url(base_url: str):
    """Apply the runner's outbound URL policy for drafts to the Connection URL.

    On a draft (ephemeral) run the runner checks only the draft's base_url, but iTrack uses the Connection URL in the
    submitted Authentication settings, which is just as request-controlled, and posts the password to it. Saved
    integrations are left alone, as the runner leaves their base_url. Raises ValueError, with text that names only
    the host and resolved address, when refused.
    """
    if not (ephemeral_run.get() and settings.EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES):
        return
    await validate_outbound_url(base_url, allowlist=settings.EPHEMERAL_BASE_URL_ALLOWLIST, what="Connection URL")


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the iTrack credentials by logging in and reading the account's time zone, for the connection test.

    Ignores a pause, so someone fixing a wrong password can test it; writes nothing.
    """
    try:
        credentials = _get_credentials(integration, auth_config=action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    try:
        await _check_draft_connection_url(credentials.base_url)
    except ValueError as e:
        return {"valid_credentials": False, "error": str(e)}
    try:
        async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
            session = await client.login(credentials.base_url, credentials.login,
                                         credentials.password.get_secret_value(), http=http)
            name = await client.get_time_zone(credentials.base_url, session, http=http)
    except ITrackAuthError as e:
        return {"valid_credentials": False, "error": str(e)}
    except ITrackConnectionError as e:
        if e.invalid_url:
            return {"valid_credentials": False, "error": _as_integration_error(e).message}
        raise _as_integration_error(e) from e
    except ITrackError as e:
        # iTrack could not say either way (rate limited, a server error, an unreadable answer): report the failure
        # rather than call the credentials invalid.
        raise _as_integration_error(e) from e
    if client.time_zone(name) is None:
        raise IntegrationBadResponseError(f"iTrack gave the account a time zone that isn't known: {name[:64]!r}",
                                          status_code=FINAL_STATUS)
    return {"valid_credentials": True}


# Saved state, read defensively: older or damaged state may hold anything (plan.md section 3)

def _is_time(value) -> bool:
    """Whether a saved value is an epoch time (a number, not a bool)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value == value and abs(value) < 1e11


async def _saved_state(integration_id: str, action_id: str, source_id: str) -> dict:
    """A saved state; {} if what's saved isn't an object."""
    value = await state_manager.get_state(integration_id, action_id, source_id=source_id)
    return value if isinstance(value, dict) else {}


def _read_to(state: dict, now_s: int) -> Optional[int]:
    """The tracker's saved read_to, at most now; None if unusable: not a time, or so far past now it's damaged."""
    read_to = state.get("read_to")
    if not _is_time(read_to) or read_to > now_s + CLOCK_TOLERANCE_SECONDS:
        return None
    return min(int(read_to), now_s)


def _sent_times(state: dict) -> Set[int]:
    sent = state.get("sent")
    if not isinstance(sent, list):
        return set()
    return {int(value) for value in sent if _is_time(value)}


def _paused_until(saved: dict, now: float) -> Optional[float]:
    """When the saved pause ends, if it hasn't; None if there's none, or it's damaged (too far ahead)."""
    until = saved.get("until")
    if not _is_time(until) or until <= now or until > now + PAUSE_SECONDS + PAUSE_CLOCK_TOLERANCE_SECONDS:
        return None
    return until


def _iso(epoch_s: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch_s))


def _as_time(epoch_s: int) -> datetime:
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc)


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


# Pull observations

class _SendTimeUp(Exception):
    """Send-by came before a request to Gundi: the rest is read and sent next run."""


class _GundiRefused(Exception):
    """Gundi refused every point of a tracker's batch: the tracker fails for the run, and nothing of the batch is
    marked sent, so it is read and sent again next run."""

    def __init__(self, error: Exception):
        self.error = error
        self.status_code = source_status_code(error)
        super().__init__(f"Gundi refused the tracker's points: {error}")


class _Api:
    """iTrack calls for one run: one login, renewed once when iTrack says the session ended, and one HTTP client."""

    def __init__(self, credentials: Credentials, http: Optional[httpx.AsyncClient] = None):
        self.credentials = credentials
        self.http = http
        self.session: Optional[Session] = None
        self.renewed = False
        self._renewing = asyncio.Lock()

    async def login(self):
        self.session = await _with_retries(client.login, self.credentials.base_url, self.credentials.login,
                                           self.credentials.password.get_secret_value(), http=self.http)

    async def _renew(self, refused: Session, error: ITrackSessionEnded) -> Session:
        """A new session, once a run; trackers reading concurrently share it."""
        async with self._renewing:
            if self.session is not refused:
                return self.session  # another tracker has renewed it already
            if self.renewed:
                raise error
            logger.info("iTrack ended the session; logging in again")
            # Used up only by a login that succeeds: a timeout here fails this tracker, and the next tracker refused
            # with the ended session tries again, rather than every tracker failing for a passing error.
            await self.login()
            self.renewed = True
            return self.session

    async def call(self, func, *args, **kwargs):
        """A call with the session; when iTrack says the session ended, it's renewed (once a run) and repeated."""
        kwargs.setdefault("http", self.http)
        session = self.session
        try:
            return await _with_retries(func, self.credentials.base_url, session, *args, **kwargs)
        except ITrackSessionEnded as e:
            error = e
        session = await self._renew(session, error)
        return await _with_retries(func, self.credentials.base_url, session, *args, **kwargs)


def _drop_reason(point: Point, sent: Set[int], now_s: int) -> Optional[str]:
    if point.timestamp_ms // 1000 in sent:
        return ALREADY_SENT
    if point.timestamp_ms > (now_s + FUTURE_TOLERANCE_SECONDS) * 1000:
        return IN_THE_FUTURE
    if point.latitude == 0 and point.longitude == 0:
        return ZERO_POSITION
    if not (-90.0 <= point.latitude <= 90.0 and -180.0 <= point.longitude <= 180.0):
        return OUT_OF_RANGE
    return None


def _observation(tracker: Tracker, point: Point, subject_type: str) -> dict:
    """A point as a Gundi observation, laid out as v1 sent it, with the tracker's label as its name and the subject
    type v1 got from its device-group settings (plan.md section 0)."""
    return {
        "source": tracker.id,
        # As Wells Fargo (source_name = name or id): v1 sent none, and EarthRanger named the subject after the id.
        "source_name": tracker.label or tracker.id,
        "subject_type": subject_type,
        "type": "tracking-device",
        "recorded_at": point.recorded_at.isoformat(),
        "location": {"lat": point.latitude, "lon": point.longitude},
        "additional": dict(point.additional),
    }


def _tracker_state_id(tracker: Tracker) -> str:
    return f"tracker:{tracker.id}"


def _reported_source_id(problem: str, tracker: Tracker) -> str:
    return f"{REPORTED_SOURCE_ID}:{problem}:{tracker.id}"


class _Problem(NamedTuple):
    tracker: Tracker
    kind: str  # BLOCKED, UNKNOWN or KEEPS_FAILING
    error: Optional[str]
    status_code: Optional[int]
    failing_since: Optional[float]


class _ObservationsPuller:
    def __init__(self, integration_id: str, api: _Api, config: PullObservationsConfig, tz: ZoneInfo,
                 deadline: float, send_by: float, hard_stop: float):
        self.integration_id = integration_id
        self.api = api
        self.config = config
        self.tz = tz
        self.deadline = deadline  # after this, no further iTrack call is made
        self.send_by = send_by  # after this, no further batch is sent to Gundi
        self.hard_stop = hard_stop  # a send still in flight at this time is cut off
        self.shared_labels: set = set()
        self.sent = 0
        self.rejected = 0  # observations Gundi refused one by one, skipped as bad data
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.dropped = {ZERO_POSITION: 0, OUT_OF_RANGE: 0, ALREADY_SENT: 0, DUPLICATE: 0, IN_THE_FUTURE: 0}
        self.unreadable = 0
        self.unreadable_by_tracker: Dict[str, int] = {}
        self.unreadable_sample: Optional[str] = None
        self.clipped_reads = 0  # track/read answers iTrack clipped (limit_exceeded)
        self.shortened_windows = 0  # windows halved after "time span too big" (211)
        self.failed_this_run: Dict[Tuple[str, Optional[int]], List[Tracker]] = {}
        self.problems: List[_Problem] = []
        self.skipped: set = set()  # ids of trackers that failed this run
        self.causes: Dict[str, Tuple[str, Optional[int]]] = {}
        self.timed_out: set = set()  # cut off by the run's time, pulled first next run
        self.behind: set = set()  # read their READS_PER_TRACKER_PER_RUN without reaching now

    def _time_is_up(self) -> bool:
        return _clock() >= self.deadline

    def label(self, tracker: Tracker) -> str:
        """A tracker's label, with its id when it has none or shares it with another tracker."""
        if not tracker.label:
            return f"iTrack tracker {tracker.id}"
        if tracker.label in self.shared_labels:
            return f"{tracker.label} (iTrack tracker {tracker.id})"
        return tracker.label

    async def _warn(self, title: str, **data) -> bool:
        """Log a warning and publish it to the activity log; whether it was published."""
        logger.warning("%s (integration %s)", title, self.integration_id)
        try:
            await log_action_activity(integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID,
                                      title=title, level=LogLevel.WARNING, data=data or None)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the tracker or the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)
            return False
        return True

    async def _save_state(self, tracker: Tracker, state: dict):
        """Save a tracker's state; a failure is logged, not raised: points not marked sent are read again."""
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                          source_id=_tracker_state_id(tracker))
        except Exception:
            logger.exception("Could not save tracker %s's state (integration %s)", self.label(tracker),
                             self.integration_id)

    # Sending

    async def _post(self, chunk: List[Tuple[Point, dict]], accepted: List[Point],
                    refused: List[Tuple[Point, Exception]]) -> None:
        """Post observations, adding each to `accepted`, or to `refused` (with Gundi's error) when Gundi refuses it
        on its own.

        A request Gundi rejects for its data is split in halves, so only the observations it refuses are skipped.
        """
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await asyncio.wait_for(
                send_observations_to_gundi(observations=[observation for _, observation in chunk],
                                           integration_id=self.integration_id),
                timeout=max(self.hard_stop - _clock(), 0))
        except asyncio.TimeoutError:
            # Cut off at the hard stop: not known to be accepted, so it is sent again next run.
            raise _SendTimeUp() from None
        except Exception as e:
            # Gundi's token endpoint answers a failed login with its own status (a 400 among them): that's no
            # verdict on the points.
            if isinstance(e, AuthenticationError) or source_status_code(e) not in GUNDI_REJECTED_DATA_STATUSES:
                raise
            if len(chunk) == 1:
                refused.append((chunk[0][0], e))
                return
            if self.split_requests_left < 2:
                # The refused points can't be told from the good ones this run: the tracker fails alone, and the
                # batch (less what Gundi accepted) is sent again next run.
                raise _GundiRefused(e) from None
            self.split_requests_left -= 2
            half = len(chunk) // 2
            await self._post(chunk[:half], accepted, refused)
            await self._post(chunk[half:], accepted, refused)
            return
        self.sent += len(chunk)
        accepted.extend(point for point, _ in chunk)

    async def _send(self, tracker: Tracker, points: List[Point], state: dict, sent: Set[int]) -> bool:
        """Send the points in batches, marking each sent (in `sent` and the saved state) once Gundi has answered it;
        False if send-by came first.

        A point Gundi refuses on its own is skipped (marked sent) when Gundi accepted other points of the same batch,
        which are the tracker's own: then the refusal is about that point's data. When Gundi refuses every point of a
        batch, nothing is skipped: the fault may be Gundi's (its configuration, say), so the tracker fails for this run
        (_GundiRefused), and its points are read and sent again next run. A parked tracker often has one new point a
        run, so a batch of one is common: see _skip_lone_refusal.
        """
        for start in range(0, len(points), OBSERVATIONS_BATCH_SIZE):
            batch = [(point, _observation(tracker, point, self.config.subject_type))
                     for point in points[start:start + OBSERVATIONS_BATCH_SIZE]]
            accepted: List[Point] = []
            refused: List[Tuple[Point, Exception]] = []
            skip = False
            try:
                await self._post(batch, accepted, refused)
                if refused:
                    skip = bool(accepted) or (len(batch) == 1 and self._skip_lone_refusal(batch[0][0], state))
                    if not skip:
                        raise _GundiRefused(refused[-1][1])
            except _SendTimeUp:
                return False
            finally:
                answered = list(accepted)
                if skip:
                    self.rejected += len(refused)
                    logger.warning("Gundi refused %s points of tracker %s; skipped (%s; integration %s)",
                                   len(refused), self.label(tracker), refused[-1][1], self.integration_id)
                    answered += [point for point, _ in refused]
                if answered:
                    times = {point.timestamp_ms // 1000 for point in answered}
                    sent.update(times)
                    state["sent"] = sorted(sent)
                    if isinstance(state.get("refused"), dict) and state["refused"].get("at") in times:
                        state.pop("refused")  # answered: accepted, or skipped
                    await self._save_state(tracker, state)
        return True

    def _skip_lone_refusal(self, point: Point, state: dict) -> bool:
        """Whether to skip a tracker's only new point, which Gundi refused on its own, counting the refusal in the
        tracker's state (saved when the tracker fails).

        Skipped once Gundi has refused it in LONE_REFUSAL_RUNS_BEFORE_SKIP runs and accepted other points in this one,
        so the refusals aren't Gundi refusing everything. Points of other trackers accepted this run are no proof on
        their own (Chris's review of PR #1): the refusal may be about this tracker's observations, which a fix would
        let through.
        """
        at = point.timestamp_ms // 1000
        held = state.get("refused")
        runs = held.get("runs") if isinstance(held, dict) and held.get("at") == at else None
        runs = (runs if isinstance(runs, int) and not isinstance(runs, bool) and runs > 0 else 0) + 1
        if runs >= LONE_REFUSAL_RUNS_BEFORE_SKIP and self.sent > 0:
            return True
        state["refused"] = {"at": at, "runs": runs}
        return False

    # Reading

    def _new_points(self, tracker: Tracker, points: List[Point], sent: Set[int], now_s: int) -> List[Point]:
        """The points to send, oldest first: not sent before, not repeated, not in the future, with a usable
        location."""
        new, seen = [], set()
        for point in points:
            reason = _drop_reason(point, sent, now_s)
            if reason is None and point.timestamp_ms in seen:
                reason = DUPLICATE  # the same GPS time twice: only the first is sent (the sent list is by time)
            if reason:
                self.dropped[reason] += 1
                continue
            seen.add(point.timestamp_ms)
            new.append(point)
        new.sort(key=lambda point: point.timestamp_ms)
        return new

    async def pull_tracker(self, tracker: Tracker):
        if self._time_is_up():
            self.timed_out.add(tracker.id)
            return
        state = await _saved_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, _tracker_state_id(tracker))
        now_s = int(_now())
        read_to = _read_to(state, now_s)
        if read_to is None and state.get("read_to") is not None:
            # Read again from the lookback: points sent twice are dropped downstream, skipped ones are lost. Cleared
            # from the state, so this is logged once rather than every run.
            logger.warning("Ignored tracker %s's saved read_to %r: it isn't a time up to now (integration %s)",
                           self.label(tracker), state.pop("read_to"), self.integration_id)
        sent = _sent_times(state)
        if read_to is None:
            start = now_s - self.config.initial_lookback_days * SECONDS_PER_DAY
        else:
            start = max(read_to - READ_OVERLAP_SECONDS, now_s - MAX_LOOKBACK_DAYS * SECONDS_PER_DAY)
        window, reads = WINDOW_SECONDS, 0
        try:
            while start < now_s:
                if reads >= READS_PER_TRACKER_PER_RUN:
                    self.behind.add(tracker.id)
                    break
                if self._time_is_up():
                    self.timed_out.add(tracker.id)
                    return
                end = min(start + window, now_s)
                reads += 1
                try:
                    track = await self.api.call(client.read_track, tracker.id, _as_time(start), _as_time(end),
                                                self.tz)
                except ITrackWindowTooLong:
                    # Halved from the span asked for (a short last window included), down to MIN_WINDOW_SECONDS.
                    if end - start <= MIN_WINDOW_SECONDS:
                        raise
                    window = max((end - start) // 2, MIN_WINDOW_SECONDS)
                    self.shortened_windows += 1
                    continue
                if track.unreadable:
                    self.unreadable += track.unreadable
                    label = self.label(tracker)
                    self.unreadable_by_tracker[label] = self.unreadable_by_tracker.get(label, 0) + track.unreadable
                    self.unreadable_sample = track.sample
                    logger.warning("Could not read %s points of tracker %s (integration %s)", track.unreadable,
                                   label, self.integration_id)
                if track.limit_exceeded and not track:
                    # Clipped, with no point to carry on from: moving past the window would lose what was cut off.
                    # A shorter window may hold readable points within the limit; at the shortest, the tracker fails.
                    if end - start <= MIN_WINDOW_SECONDS:
                        raise ITrackBadResponse(what="track", reason="clipped (limit_exceeded) with no readable point")
                    window = max((end - start) // 2, MIN_WINDOW_SECONDS)
                    self.shortened_windows += 1
                    continue
                new = self._new_points(tracker, track, sent, now_s)
                if not await self._send(tracker, new, state, sent):
                    self.timed_out.add(tracker.id)  # the next run carries on from the saved state
                    return
                if track.limit_exceeded and track:
                    # iTrack clipped the window: carry on from its last point (assuming the end was clipped; plan.md
                    # section 0). If that's the window's start, move on a second, so the read can't loop: the point
                    # at the boundary is read twice and dropped as already sent.
                    self.clipped_reads += 1
                    last = max(point.timestamp_ms for point in track) // 1000
                    done_to = last if last > start else start + 1
                else:
                    done_to = end
                state["read_to"] = done_to
                # Only times within the next read's overlap can be read again.
                sent.difference_update({moment for moment in sent if moment < done_to - READ_OVERLAP_SECONDS})
                state["sent"] = sorted(sent)
                await self._save_state(tracker, state)
                start = done_to
        except _GundiRefused as e:
            await self._failed(tracker, state, str(e), e.status_code, REJECTED_BY_GUNDI)
            return
        except ITrackError as e:
            if _is_systemic(e):
                raise
            if isinstance(e, ITrackTrackerRefused):
                cause = REFUSED_BY_ITRACK
            elif isinstance(e, ITrackConnectionError):
                cause = ITRACK_UNREACHABLE  # timed out, say: one slow tracker doesn't end the run
            elif isinstance(e, ITrackSessionEnded):
                cause = SESSION_REFUSED  # refused even after the run's one renewal
            else:
                cause = FROM_ITRACK
            await self._failed(tracker, state, str(e), getattr(e, "status_code", None), cause,
                               blocked=isinstance(e, ITrackTrackerRefused) and e.blocked,
                               unknown=isinstance(e, ITrackTrackerRefused) and not e.blocked)
            return
        if state.get("failures"):
            for key in ("failures", "failing_since", "last_error"):
                state.pop(key, None)
            await self._save_state(tracker, state)

    async def _failed(self, tracker: Tracker, state: dict, error: str, status_code: Optional[int], cause: str, *,
                      blocked: bool = False, unknown: bool = False):
        """Record a tracker's failure; it's reported at the end of the run (see _report)."""
        logger.warning("Skipped tracker %s this run: %s (integration %s)", self.label(tracker), error,
                       self.integration_id)
        self.skipped.add(tracker.id)
        self.causes[tracker.id] = (cause, status_code)
        failures = state.get("failures")
        state["failures"] = (failures if isinstance(failures, int) and not isinstance(failures, bool) else 0) + 1
        since = state.get("failing_since")
        state["failing_since"] = since if _is_time(since) else _now()
        state["last_error"] = error
        await self._save_state(tracker, state)
        # Reported at once, as they won't pass on their own: blocked (its tariff ended) or unknown to iTrack.
        kind = BLOCKED if blocked else UNKNOWN if unknown else None
        if kind:
            self.problems.append(_Problem(tracker, kind, error, status_code, state["failing_since"]))
        elif state["failures"] > FAILED_RUNS_BEFORE_DAILY_REPORT:
            self.problems.append(_Problem(tracker, KEEPS_FAILING, error, status_code, state["failing_since"]))
        else:
            self.failed_this_run.setdefault((error, status_code), []).append(tracker)

    # Reporting: at most three warnings a run

    async def _report(self):
        """The run's warnings: the trackers that failed this run, those that can't be pulled, unreadable points.

        The first needs no Redis, so it goes first. The others are throttled through Redis; when Redis fails or is
        slow they are reported rather than hidden.
        """
        if self.failed_this_run:
            await self._report_failed_this_run()
        if self.problems:
            await self._report_problems()
        if self.unreadable:
            await self._report_unreadable()

    async def _report_failed_this_run(self):
        trackers = sum(len(group) for group in self.failed_this_run.values())
        groups = sorted(self.failed_this_run.items(), key=lambda item: (item[0][0], item[0][1] or 0))
        title = f"Could not read {_plural(trackers, 'tracker')} this run; they are read again next run"
        if len(groups) == 1:
            title += f": {groups[0][0][0]}"
        await self._warn(title, trackers=trackers, errors=[
            {"error": error, "status_code": status_code, "trackers": sorted(map(self.label, group))}
            for (error, status_code), group in groups])

    async def _report_problems(self):
        due = await self._not_reported(self.problems)
        if not due:
            return
        reasons = {
            BLOCKED: "iTrack refuses to read it: the tracker is blocked (its tariff may have ended)",
            UNKNOWN: "iTrack doesn't know this tracker, though it lists it",
            KEEPS_FAILING: f"failed {FAILED_RUNS_BEFORE_DAILY_REPORT} runs or more in a row",
        }
        title = f"{_plural(len(due), 'tracker')} can't be pulled"
        if len(due) < len(self.problems):
            title += (f"; {len(self.problems) - len(due)} more were reported in the last "
                      f"{REPORT_EVERY_SECONDS // 3600} h")
        details = []
        for problem in sorted(due, key=lambda p: (p.kind, self.label(p.tracker))):
            detail = {"tracker": self.label(problem.tracker), "reason": reasons[problem.kind]}
            if problem.error:
                detail.update(error=problem.error, status_code=problem.status_code)
            if problem.failing_since is not None:
                detail["failing_since"] = _iso(problem.failing_since)
            details.append(detail)
        if await self._warn(title, trackers=details,
                            reported=f"once every {REPORT_EVERY_SECONDS // 3600} h per tracker, and on the run that "
                                     "first finds it",
                            action="Check these trackers in iTrack, or remove them from the account if they are no "
                                   "longer tracked."):
            await self._mark_reported(due)

    async def _not_reported(self, problems: List[_Problem]) -> List[_Problem]:
        """The problems not reported within REPORT_EVERY_SECONDS. Should Redis fail or be slow, all of them."""
        async def reported(problem: _Problem) -> bool:
            try:
                return bool(await state_manager.get_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                    source_id=_reported_source_id(problem.kind, problem.tracker)))
            except Exception:
                logger.exception("Could not check when tracker %s was last reported (integration %s); "
                                 "reporting it.", self.label(problem.tracker), self.integration_id)
                return False

        try:
            flags = await asyncio.wait_for(asyncio.gather(*map(reported, problems)), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out checking which trackers were reported (integration %s); reporting all.",
                           self.integration_id)
            return list(problems)
        return [problem for problem, flag in zip(problems, flags, strict=True) if not flag]

    async def _mark_reported(self, problems: List[_Problem]):
        """Mark problems reported for REPORT_EVERY_SECONDS; any not marked are reported again next run."""
        try:
            results = await asyncio.wait_for(asyncio.gather(
                *(state_manager.set_if_absent(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                              ttl_seconds=REPORT_EVERY_SECONDS,
                                              source_id=_reported_source_id(problem.kind, problem.tracker))
                  for problem in problems), return_exceptions=True), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out marking trackers reported (integration %s); they are reported again next run.",
                           self.integration_id)
            return
        for problem, result in zip(problems, results, strict=True):
            if isinstance(result, Exception):
                logger.error("Could not mark tracker %s reported (integration %s); it is reported again next run.",
                             self.label(problem.tracker), self.integration_id, exc_info=result)

    async def _report_unreadable(self):
        try:
            last = await asyncio.wait_for(state_manager.get_state(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=UNREADABLE_REPORT_SOURCE_ID),
                REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when unreadable points were last reported (integration %s); "
                             "reporting them.", self.integration_id)
            last = {}
        if not isinstance(last, dict):
            last = {}
        at, count = last.get("at"), last.get("count")
        recent = _is_time(at) and 0 <= _now() - at < REPORT_EVERY_SECONDS
        jumped = isinstance(count, int) and self.unreadable >= UNREADABLE_REPORT_JUMP * max(count, 1)
        if recent and not jumped:
            return
        title = (f"iTrack sent {_plural(self.unreadable, 'point')} v2 couldn't read; they were skipped, and the rest "
                 "of each tracker's points were sent")
        if await self._warn(title, points=self.unreadable,
                            by_tracker=dict(sorted(self.unreadable_by_tracker.items())),
                            sample=self.unreadable_sample,
                            reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h, sooner if the count "
                                     f"grows {UNREADABLE_REPORT_JUMP}-fold"):
            try:
                await asyncio.wait_for(state_manager.set_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"at": _now(), "count": self.unreadable},
                    source_id=UNREADABLE_REPORT_SOURCE_ID), REPORT_STATE_TIMEOUT_SECONDS)
            except Exception:
                logger.exception("Could not record the unreadable-points report (integration %s)",
                                 self.integration_id)

    # The run

    async def _save_resume_point(self, trackers: List[Tracker], finished: set):
        """Record the first tracker not finished, so the next run starts with it; kept even when the run fails."""
        resume = next((tracker.id for tracker in trackers if tracker.id not in finished), None)
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"tracker": resume},
                                          source_id=RESUME_SOURCE_ID)
        except Exception:
            logger.exception("Could not save where integration %s's pull stopped; the next run starts from the top.",
                             self.integration_id)

    async def run(self, trackers: List[Tracker]) -> dict:
        queue = deque(trackers)
        started: set = set()
        finished: set = set()

        async def worker():
            while queue and not self._time_is_up():
                tracker = queue.popleft()
                started.add(tracker.id)
                await self.pull_tracker(tracker)
                if tracker.id not in self.timed_out:
                    finished.add(tracker.id)

        try:
            tasks = [asyncio.ensure_future(worker()) for _ in range(min(TRACKER_CONCURRENCY, len(trackers)) or 1)]
            try:
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            except asyncio.CancelledError:
                # The runner's limit: nothing more is waited for.
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                try:
                    await asyncio.wait_for(self._report(), CANCELLED_REPORT_TIMEOUT_SECONDS)
                except Exception:
                    logger.exception("Could not report the skipped trackers of a cancelled run (integration %s)",
                                     self.integration_id)
                raise
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            # Every failed worker's error is read, so asyncio doesn't report the others as never retrieved.
            errors = [task.exception() for task in done if not task.cancelled() and task.exception()]
            # Rate limiting first, should another error end a worker at the same time: it saves the pause.
            errors.sort(key=lambda error: not (isinstance(error, ITrackError) and _is_systemic(error)))
            # Reported even when the run then fails, as those trackers were skipped all the same.
            try:
                await asyncio.wait_for(self._report(), REPORT_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                logger.warning("Ran out of time reporting the skipped trackers (integration %s); trackers not yet "
                               "reported are reported on a later run.", self.integration_id)
            except Exception:
                # The report is about the run; it must not fail it, or hide the error that ended it.
                logger.exception("Could not report the skipped trackers (integration %s)", self.integration_id)
            if errors:
                raise errors[0]
        finally:
            await self._save_resume_point(trackers, finished)

        reached = started - self.timed_out
        if reached and reached <= self.skipped:
            self._fail_every_tracker(reached, len(trackers))
        return {
            "trackers": len(trackers),
            "observations_sent": self.sent,
            "observations_rejected": self.rejected,
            "dropped": dict(self.dropped),
            "unreadable_points": self.unreadable,
            "clipped_reads": self.clipped_reads,
            "shortened_windows": self.shortened_windows,
            "trackers_skipped": len(self.skipped),
            "trackers_behind": len(self.behind),
            "trackers_left_for_next_run": len(trackers) - len(finished),
        }

    def _fail_every_tracker(self, reached: set, trackers: int):
        """Fail a run in which every tracker it reached failed, naming where the failures came from: such a run
        sends nothing, so it fails visibly."""
        causes = {self.causes.get(tracker_id, (FROM_ITRACK, None)) for tracker_id in reached}
        kinds = {cause for cause, _ in causes}
        counted = f"{len(reached)} of {trackers}"
        if kinds == {REFUSED_BY_ITRACK}:
            raise IntegrationBadResponseError(
                f"iTrack refuses to read every tracker this run reached ({counted}): they are blocked or unknown; see "
                "the warnings above.", status_code=FINAL_STATUS)
        if kinds == {SESSION_REFUSED}:
            raise _as_integration_error(ITrackSessionEnded(
                what="track", code=None, description=f"every tracker this run reached ({counted})",
                status_code=FINAL_STATUS))
        if kinds == {REJECTED_BY_GUNDI}:
            raise IntegrationError(f"Gundi refused the points of every tracker this run reached ({counted}); they are "
                                   "sent again next run. See the warnings above.")
        if kinds == {ITRACK_UNREACHABLE}:
            raise IntegrationConnectionError(
                f"iTrack's answer didn't come for every tracker this run reached ({counted}); see the warnings above.")
        status_codes = {status for _, status in causes}
        if kinds == {FROM_ITRACK} and status_codes and all(status and status >= 500 for status in status_codes):
            # Server errors may pass: left retryable.
            raise IntegrationBadResponseError(
                f"iTrack answered a server error for every tracker this run reached ({counted}); see the warnings "
                "above.", status_code=max(status_codes))
        raise IntegrationBadResponseError(
            f"Every tracker this run reached failed on iTrack's answers ({counted}); see the warnings above.",
            status_code=FINAL_STATUS)


def _in_resume_order(trackers: List[Tracker], resume: Optional[str]) -> List[Tracker]:
    """The trackers, starting with the one an earlier run didn't finish."""
    ids = [tracker.id for tracker in trackers]
    if resume not in ids:
        return list(trackers)
    start = ids.index(resume)
    return trackers[start:] + trackers[:start]


def _unique(trackers: List[Tracker]) -> List[Tracker]:
    """Each id once: two entries with one id would share a state, and read and send the same points twice."""
    seen, unique = set(), []
    for tracker in trackers:
        if tracker.id not in seen:
            seen.add(tracker.id)
            unique.append(tracker)
    return unique


def _shared_labels(trackers: List[Tracker]) -> set:
    labels: Dict[str, int] = {}
    for tracker in trackers:
        if tracker.label:
            labels[tracker.label] = labels.get(tracker.label, 0) + 1
    return {label for label, count in labels.items() if count > 1}


async def _pause(integration_id: str, error: ITrackError) -> IntegrationError:
    """Save a pause, and return the error to end the run with. Saved before the run raises, so Pub/Sub's redeliveries
    of this run find it and end quietly."""
    until = _now() + PAUSE_SECONDS
    try:
        await state_manager.set_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                      {"until": until, "reason": str(error)}, source_id=PAUSE_SOURCE_ID)
    except Exception:
        logger.exception("Could not save the pause (integration %s)", integration_id)
    mapped = _as_integration_error(error)
    message = f"{mapped.message} No run calls iTrack until {_iso(until)} ({PAUSE_SECONDS // 60} min)."
    return type(mapped)(message, status_code=mapped.status_code)


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float, send_by: float, hard_stop: float) -> dict:
    # A stale pooled connection fails as ITrackConnectionError, which is retried on a fresh one.
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        return await _pull_with(_Api(credentials, http), integration_id, config, deadline, send_by, hard_stop)


async def _pull_with(api: _Api, integration_id: str, config: PullObservationsConfig, deadline: float,
                     send_by: float, hard_stop: float) -> dict:
    pause = await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, PAUSE_SOURCE_ID)
    paused_until = _paused_until(pause, _now())
    if paused_until is not None:
        # The run that hit the problem logged it; a scheduled run, a redelivery or "Run now" ends quietly.
        logger.info("Integration %s is paused until %s; skipping this run.", integration_id, _iso(paused_until))
        return {"skipped": f"Paused until {_iso(paused_until)}: {pause.get('reason') or 'see the earlier error'}",
                "paused_until": _iso(paused_until)}
    try:
        await api.login()
        name = await api.call(client.get_time_zone)
        tz = client.time_zone(name)
        if tz is None:
            raise IntegrationBadResponseError(
                f"iTrack gave the account a time zone that isn't known: {name[:64]!r}", status_code=FINAL_STATUS)
        listed = await api.call(client.list_trackers)
        if pause:
            # A run got through, so the pause is over: clear it, so it isn't read again.
            try:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=PAUSE_SOURCE_ID)
            except Exception:
                logger.exception("Could not clear the ended pause (integration %s)", integration_id)
        if listed.unreadable:
            logger.warning("Skipped %s tracker entries without an id (integration %s)", listed.unreadable,
                           integration_id)
        trackers = _unique(list(listed))
        # A tracker whose tariff ended is refused (code 208): not read, and counted without a warning, so a lapsed
        # tariff doesn't warn every run (plan.md section 0). v1 read it and crashed.
        blocked = [tracker for tracker in trackers if tracker.blocked]
        trackers = [tracker for tracker in trackers if not tracker.blocked]
        puller = _ObservationsPuller(integration_id, api, config, tz, deadline, send_by, hard_stop)
        puller.shared_labels = _shared_labels(trackers)
        resume = (await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, RESUME_SOURCE_ID)).get("tracker")
        result = await puller.run(_in_resume_order(trackers, resume))
        return {**result, "trackers_blocked": len(blocked), "tracker_entries_unreadable": listed.unreadable,
                "clone_trackers": sum(1 for tracker in trackers if tracker.clone), "time_zone": name}
    except (ITrackAuthError, ITrackRateLimited) as e:
        raise await _pause(integration_id, e) from e
    except ITrackError as e:
        raise _as_integration_error(e) from e


@action_title("Pull Observations")
@crontab_schedule("*/10 * * * *")  # as v1's (help article; the live job is to confirm, plan.md section 0)
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull the points of every tracker on the iTrack account into Gundi."""
    credentials = _get_credentials(integration)
    integration_id = str(integration.id)
    locked_at = _clock()
    # Not run on the ephemeral path, where set_if_absent writes nothing and answers False: the runner runs only
    # reference and auth actions there (action_runner.py), and the pull's sends would be refused anyway.
    if not await state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS):
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"skipped": "A previous pull for this integration is still running."}
    try:
        deadline, send_by, hard_stop = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by, hard_stop)
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a later run may hold
            # it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=RUN_LOCK_SOURCE_ID)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
