"""Client for the iTrack API, which is Navixy's user API (navixy.com/docs/navixy-api).

What the API does, from the Gundi v1 connector (cdip-integrations/itrack/itrack_main.py), Navixy's docs and an
unauthenticated look at api.itrack.live (cdip-integrations/itrack/plan.md, section 0):

- `POST {api root}/user/auth` with the form `login`, `password` returns `hash`, the session. Every other call sends it
  in the header `Authorization: NVX <hash>`, as Navixy recommends: v1 sent it in form bodies, and once in a query
  string, which Navixy calls "for testing only".
- Every answer is JSON with `success`. An error is `{"success": false, "status": {"code", "description"}}`, mostly
  with HTTP 400 (403 for some codes, 429 for code 15), so the code in the body decides, not the HTTP status.
- `user/settings/read` gives the account's time zone (`settings.time_zone`, an IANA name), as v1 read it. It isn't in
  Navixy's current docs, which read it from `user/get_info`; that is the fallback (which one iTrack answers is to
  verify with working credentials).
- `tracker/list` lists the account's trackers: `id`, `label`, `clone`, `source.blocked` ("its tariff ended").
- `track/read` with `tracker_id`, `from`, `to` (`YYYY-MM-DD HH:MM:SS` in the account's time zone) lists the points
  whose GPS time is in the window. `limit_exceeded: true` means the window was "silently clipped"; code 211 means
  it is too long.

No form body, session hash or password ever leaves this module in an error's text, and no error is raised from an
httpx error (which holds the request), so a traceback can't show them either.

This module is independent of Gundi: functions take plain values, return plain values, and raise the exceptions
below. Retries, re-login, pauses and time budgets are the caller's concern.
"""
import json
import math
from datetime import datetime, timezone
from typing import Any, Dict, List, NamedTuple, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx

DEFAULT_TIMEOUT = httpx.Timeout(30.0, connect=5.0)

TIME_FORMAT = "%Y-%m-%d %H:%M:%S"  # Navixy's date/time format, in the account's time zone
# How much of an unreadable point, or of an error description, is kept.
SAMPLE_LENGTH = 200

# Navixy status codes (navixy.com/docs/navixy-api, general/errors), as the caller needs to tell them apart.
SESSION_ENDED_CODES = frozenset({3, 4})  # wrong user hash; user or session not found / session ended
RATE_LIMITED_CODE = 15  # too many requests; also "some concurrency limits"
# A refused login. 102 is "Wrong login or password" (what api.itrack.live answered the test account, 2026-12-15);
# 103 "User not activated"; 248 is listed beside 102 in the plan, to verify.
LOGIN_REFUSED_CODES = frozenset({102, 103, 248})
TRACKER_BLOCKED_CODE = 208  # "Device blocked": its tariff ended
TRACKER_UNKNOWN_CODES = frozenset({201, 204})  # not found
WINDOW_TOO_LONG_CODE = 211  # "Requested time span is too big"

# The point fields v1 sent in `additional`, and which of them v1's model read as whole numbers (speed 40.7 → 40).
WHOLE_NUMBER_FIELDS = ("alt", "heading", "satellites", "speed")


# Errors

class ITrackError(Exception):
    """Base class for iTrack client errors."""


class ITrackConnectionError(ITrackError):
    """iTrack could not be reached, or the connection broke before a full answer arrived."""

    def __init__(self, *, what: str, error_type: str, unreachable: bool = False, invalid_url: bool = False):
        self.what = what
        self.error_type = error_type  # the httpx error's name only: the error itself holds the request
        self.unreachable = unreachable  # no connection at all (as opposed to one slow answer)
        self.invalid_url = invalid_url  # the API root can't be sent to at all
        super().__init__(f"Could not reach iTrack for the {what} request: {error_type}")


class ITrackRequestRejected(ITrackError):
    """iTrack answered with an HTTP error status and no Navixy status in the body (a proxy's error page, say)."""

    def __init__(self, *, what: str, status_code: int):
        self.what = what
        self.status_code = status_code
        super().__init__(f"iTrack rejected the {what} request: HTTP {status_code}")


class ITrackBadResponse(ITrackError):
    """iTrack answered with something that can't be read: not JSON, or not the expected shape."""

    def __init__(self, *, what: str, reason: str, status_code: Optional[int] = None):
        self.what = what
        self.reason = reason
        self.status_code = status_code
        super().__init__(f"iTrack returned an unreadable {what} response: {reason}")


class ITrackApiError(ITrackError):
    """iTrack answered a request with a Navixy error status."""

    def __init__(self, *, what: str, code: Optional[int], description: Optional[str], status_code: int,
                 text: Optional[str] = None):
        self.what = what
        self.code = code
        self.description = description
        self.status_code = status_code
        super().__init__(text or f"iTrack answered the {what} request with an error{_detail(code, description)}")


class ITrackAuthError(ITrackApiError):
    """The login was refused: the login or password is wrong, or the user isn't activated."""

    def __init__(self, *, code: Optional[int], description: Optional[str], status_code: int):
        super().__init__(what="login", code=code, description=description, status_code=status_code,
                         text=f"iTrack refused the login{_detail(code, description)}. Check the login and password.")


class ITrackSessionEnded(ITrackApiError):
    """A request was refused because the session hash is wrong or has ended: log in again."""


class ITrackRateLimited(ITrackApiError):
    """iTrack refused a request for making too many (Navixy code 15, or HTTP 429)."""


class ITrackTrackerRefused(ITrackApiError):
    """iTrack refused to read a tracker: blocked (its tariff ended), or not found."""

    @property
    def blocked(self) -> bool:
        return self.code == TRACKER_BLOCKED_CODE


class ITrackWindowTooLong(ITrackApiError):
    """The window asked for is longer than iTrack allows (code 211): ask for a shorter one."""


def _short(text: Any) -> Optional[str]:
    if text is None:
        return None
    text = str(text).strip()
    return text[:SAMPLE_LENGTH] or None


def _detail(code: Optional[int], description: Optional[str]) -> str:
    parts = [part for part in (f"status code {code}" if code is not None else None, description) if part]
    return f" ({', '.join(parts)})" if parts else ""


# Values

class Session:
    """A login's session hash. It authorises every request, so it never shows in a repr or a traceback."""

    __slots__ = ("hash",)

    def __init__(self, hash: str):
        self.hash = hash

    def __repr__(self) -> str:
        return "Session(hash='**********')"

    def __eq__(self, other) -> bool:
        return isinstance(other, Session) and other.hash == self.hash

    def __hash__(self) -> int:
        return hash(self.hash)


class Tracker(NamedTuple):
    id: str
    label: Optional[str]
    clone: bool
    blocked: bool  # `source.blocked`: its tariff ended, so iTrack refuses to read it


class TrackerList(list):
    """The trackers of an answer that could be read, and how many couldn't (no id)."""

    def __init__(self, trackers=(), *, unreadable: int = 0):
        super().__init__(trackers)
        self.unreadable = unreadable


class Point(NamedTuple):
    recorded_at: datetime  # UTC
    timestamp_ms: int
    latitude: float
    longitude: float
    # As v1 sent it (address, alt, buffered, heading, mileage, satellites, speed), plus gsm_lbs (plan.md section 0).
    additional: Dict[str, Any]


class Track(list):
    """The points of a track/read answer that could be read, whether iTrack clipped it, and counts of what couldn't."""

    def __init__(self, points=(), *, limit_exceeded: bool = False, unreadable: int = 0,
                 sample: Optional[str] = None):
        super().__init__(points)
        self.limit_exceeded = limit_exceeded
        self.unreadable = unreadable  # points without a usable time or position
        self.sample = sample  # the last unreadable point, shortened, for the activity log


# Pure helpers

def time_zone(name: Any) -> Optional[ZoneInfo]:
    """The account's time zone from its IANA name, or None if it's missing or unknown."""
    if not isinstance(name, str) or not name.strip():
        return None
    try:
        return ZoneInfo(name.strip())
    except (ZoneInfoNotFoundError, ValueError):
        return None


def format_local(moment: datetime, tz: ZoneInfo) -> str:
    """A time as Navixy takes it: `YYYY-MM-DD HH:MM:SS` in the account's time zone."""
    return moment.astimezone(tz).strftime(TIME_FORMAT)


def parse_local(value: Any, tz: ZoneInfo) -> Optional[datetime]:
    """A Navixy time (`YYYY-MM-DD HH:MM:SS` in the account's time zone) as a UTC datetime; None if unreadable.

    An offset, should one ever come, is honoured. In a zone with daylight saving, an hour that happens twice is read
    as its first occurrence (v1 read it as the second; plan.md section 0), and windows that span the change are sent
    in local time as they are. Customers are expected to be in zones without daylight saving (plan.md section 0).
    """
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        moment = datetime.fromisoformat(value.strip())
    except ValueError:
        return None
    try:
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=tz)
        return moment.astimezone(timezone.utc)
    except (ValueError, OverflowError):  # a time at either end of the date range
        return None


def _number(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _whole(value: Any) -> Optional[int]:
    number = _number(value)
    return int(number) if number is not None else None  # truncated, as v1's pydantic int did


def _flag(value: Any) -> Optional[bool]:
    return value if isinstance(value, bool) else None


def _id(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = str(value).strip()
    return text or None


def _sample(item: Any) -> str:
    try:
        text = json.dumps(item, default=str)
    except (TypeError, ValueError):
        text = repr(item)
    return text[:SAMPLE_LENGTH]


def parse_point(item: Any, tz: ZoneInfo) -> Optional[Point]:
    """A track/read point, or None if it has no usable time or position."""
    if not isinstance(item, dict):
        return None
    recorded_at = parse_local(item.get("get_time"), tz)
    latitude, longitude = _number(item.get("lat")), _number(item.get("lng"))
    if recorded_at is None or latitude is None or longitude is None:
        return None
    address = item.get("address")
    additional = {
        "address": address if isinstance(address, str) else None,
        "alt": _whole(item.get("alt")),
        "buffered": _flag(item.get("buffered")),
        "heading": _whole(item.get("heading")),
        "mileage": _number(item.get("mileage")),
        "satellites": _whole(item.get("satellites")),
        "speed": _whole(item.get("speed")),
        # A cell-tower (LBS) position, which can be kilometres off: marked so EarthRanger users can tell (section 0).
        "gsm_lbs": _flag(item.get("gsm_lbs")),
    }
    return Point(recorded_at=recorded_at, timestamp_ms=int(recorded_at.timestamp() * 1000), latitude=latitude,
                 longitude=longitude, additional=additional)


def parse_track(items: List[Any], tz: ZoneInfo, *, limit_exceeded: bool = False) -> Track:
    points, unreadable, sample = [], 0, None
    for item in items:
        point = parse_point(item, tz)
        if point is None:
            unreadable, sample = unreadable + 1, _sample(item)
            continue
        points.append(point)
    return Track(points, limit_exceeded=limit_exceeded, unreadable=unreadable, sample=sample)


def parse_trackers(items: List[Any]) -> TrackerList:
    trackers, unreadable = [], 0
    for item in items:
        tracker_id = _id(item.get("id")) if isinstance(item, dict) else None
        if tracker_id is None:
            unreadable += 1
            continue
        label = item.get("label")
        source = item.get("source")
        label = label.strip() if isinstance(label, str) and label.strip() else None
        trackers.append(Tracker(id=tracker_id, label=label, clone=item.get("clone") is True,
                                blocked=isinstance(source, dict) and source.get("blocked") is True))
    return TrackerList(trackers, unreadable=unreadable)


# Requests

def _url(base_url: str, path: str) -> str:
    # v1 appended "/user/auth" etc. to the stored endpoint, so it was stored without a trailing slash.
    return f"{base_url.rstrip('/')}/{path}"


def _headers(session: Optional[Session]) -> Dict[str, str]:
    return {"Authorization": f"NVX {session.hash}"} if session is not None else {}


async def _post(base_url: str, path: str, form: Dict[str, str], *, session: Optional[Session], what: str,
                timeout: httpx.Timeout, http: Optional[httpx.AsyncClient]) -> httpx.Response:
    """One form POST, on `http` when given, else on a client of its own. Errors never carry the request."""
    url, headers = _url(base_url, path), _headers(session)
    try:
        if http is not None:
            return await http.post(url, data=form, headers=headers, timeout=timeout)
        async with httpx.AsyncClient(timeout=timeout) as client:
            return await client.post(url, data=form, headers=headers)
    except (httpx.InvalidURL, httpx.UnsupportedProtocol) as e:
        error = ITrackConnectionError(what=what, error_type=type(e).__name__, invalid_url=True)
    except (httpx.ConnectError, httpx.ConnectTimeout) as e:
        error = ITrackConnectionError(what=what, error_type=type(e).__name__, unreachable=True)
    except (httpx.TransportError, httpx.DecodingError) as e:
        error = ITrackConnectionError(what=what, error_type=type(e).__name__)
    # Raised outside the except blocks, so the httpx error (and its request) isn't chained in as the context.
    raise error


def _code(status: Any) -> Optional[int]:
    code = status.get("code") if isinstance(status, dict) else None
    if isinstance(code, bool):
        return None
    try:
        return int(code)
    except (TypeError, ValueError):
        return None


def _body(response: httpx.Response, what: str) -> Dict[str, Any]:
    """The answer's JSON body if it's a success; a Navixy error raised from its status code, read before the HTTP
    status (Navixy answers its errors with 400, 403 or 429)."""
    body = None
    try:
        body = response.json()
    except ValueError:
        pass
    if isinstance(body, dict) and body.get("success") is False:
        status = body.get("status")
        code, description = _code(status), _short(status.get("description") if isinstance(status, dict) else None)
        kwargs = dict(what=what, code=code, description=description, status_code=response.status_code)
        if code == RATE_LIMITED_CODE or (code is None and response.status_code == 429):
            raise ITrackRateLimited(**kwargs)
        if code in SESSION_ENDED_CODES:
            raise ITrackSessionEnded(**kwargs)
        raise ITrackApiError(**kwargs)
    if response.status_code == 429:
        raise ITrackRateLimited(what=what, code=None, description=None, status_code=429)
    if not 200 <= response.status_code < 300:
        raise ITrackRequestRejected(what=what, status_code=response.status_code)
    if body is None:
        raise ITrackBadResponse(what=what, reason="not JSON", status_code=response.status_code)
    if not isinstance(body, dict) or body.get("success") is not True:
        raise ITrackBadResponse(what=what, reason="no success flag in the response", status_code=response.status_code)
    return body


async def login(base_url: str, login: str, password: str, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                http: Optional[httpx.AsyncClient] = None) -> Session:
    """Log in and return the session. The credentials go in a form body, encoded (v1 didn't encode them)."""
    what = "login"
    response = await _post(base_url, "user/auth", {"login": login, "password": password}, session=None, what=what,
                           timeout=timeout, http=http)
    try:
        body = _body(response, what)
    except ITrackApiError as e:
        if type(e) is ITrackApiError and e.code in LOGIN_REFUSED_CODES:
            error = ITrackAuthError(code=e.code, description=e.description, status_code=e.status_code)
        else:
            error = e
    else:
        session_hash = body.get("hash")
        if not isinstance(session_hash, str) or not session_hash.strip():
            # Not a refusal: the login was accepted, but the answer isn't Navixy's (a wrong API URL, say).
            raise ITrackBadResponse(what=what, reason="no hash in the response", status_code=response.status_code)
        return Session(session_hash.strip())
    raise error


async def get_time_zone(base_url: str, session: Session, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                        http: Optional[httpx.AsyncClient] = None) -> str:
    """The account's time zone name, from `user/settings/read` as v1 read it, else from `user/get_info`.

    `user/get_info` is asked when settings/read has no time zone, or answers with anything but a session,
    rate-limit or server error. Raises ITrackBadResponse when neither gives one.
    """
    kwargs = dict(session=session, timeout=timeout, http=http)
    try:
        body = _body(await _post(base_url, "user/settings/read", {}, what="settings", **kwargs), "settings")
    except (ITrackSessionEnded, ITrackRateLimited):
        raise
    except ITrackApiError as e:
        if e.status_code >= 500:
            raise
        body = {}
    except ITrackBadResponse:
        body = {}
    except ITrackRequestRejected as e:
        if e.status_code >= 500:
            raise
        body = {}  # a host without the call (it isn't in Navixy's current docs): a 404 or 405 page, say
    settings = body.get("settings")
    name = settings.get("time_zone") if isinstance(settings, dict) else None
    if isinstance(name, str) and name.strip():
        return name.strip()
    body = _body(await _post(base_url, "user/get_info", {}, what="user info", **kwargs), "user info")
    for holder in (body.get("user_info"), body.get("user"), body):
        name = holder.get("time_zone") if isinstance(holder, dict) else None
        if isinstance(name, str) and name.strip():
            return name.strip()
    raise ITrackBadResponse(what="settings", reason="no time zone in user/settings/read or user/get_info")


async def list_trackers(base_url: str, session: Session, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                        http: Optional[httpx.AsyncClient] = None) -> TrackerList:
    what = "tracker list"
    body = _body(await _post(base_url, "tracker/list", {}, session=session, what=what, timeout=timeout, http=http),
                 what)
    items = body.get("list")
    if not isinstance(items, list):
        raise ITrackBadResponse(what=what, reason="expected list to be a list")
    return parse_trackers(items)


async def read_track(base_url: str, session: Session, tracker_id: str, start: datetime, end: datetime,
                     tz: ZoneInfo, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                     http: Optional[httpx.AsyncClient] = None) -> Track:
    """The tracker's points with a GPS time from `start` to `end`, sent in the account's time zone `tz`.

    `simplify`, `filter` and `include_gsm_lbs` are left at Navixy's defaults, as v1 did (plan.md section 0).
    """
    what = "track"
    form = {"tracker_id": tracker_id, "from": format_local(start, tz), "to": format_local(end, tz)}
    response = await _post(base_url, "track/read", form, session=session, what=what, timeout=timeout, http=http)
    try:
        body = _body(response, what)
    except ITrackApiError as e:
        if type(e) is not ITrackApiError:
            raise
        kwargs = dict(what=what, code=e.code, description=e.description, status_code=e.status_code)
        if e.code == TRACKER_BLOCKED_CODE or e.code in TRACKER_UNKNOWN_CODES:
            error = ITrackTrackerRefused(**kwargs)
        elif e.code == WINDOW_TOO_LONG_CODE:
            error = ITrackWindowTooLong(**kwargs)
        else:
            error = e
    else:
        items = body.get("list")
        if not isinstance(items, list):
            raise ITrackBadResponse(what=what, reason="expected list to be a list", status_code=response.status_code)
        return parse_track(items, tz, limit_exceeded=body.get("limit_exceeded") is True)
    raise error
