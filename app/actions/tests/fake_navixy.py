"""A fake iTrack (Navixy) API and an in-memory state store, shared by the action tests.

The fake answers the way Navixy's docs describe and v1 used the API: form POSTs, errors as `success: false` with a
status code in the body (mostly HTTP 400), the session hash in `Authorization: NVX <hash>`, times in the account's
time zone. Its behaviour where the live API is still to verify (plan.md section 0) is the plan's assumption: `from`
and `to` inclusive, and a clipped response (`limit_exceeded`) cut at its end.
"""
import json
from datetime import datetime, timezone
from typing import Dict, List, Optional
from urllib.parse import parse_qs
from zoneinfo import ZoneInfo

import httpx

HOST = "https://itrack.example.test"
BASE_URL = HOST
LOGIN = "fleet1@example.test"
PASSWORD = "p&ss+w=rd%Zq9"  # characters a hand-built form body (v1's) would change in transit
ZONE = "Africa/Johannesburg"  # UTC+2, no daylight saving
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
NOW = datetime(2026, 12, 15, 8, 0, tzinfo=timezone.utc).timestamp()  # 10:00 in Johannesburg
MINUTE = 60
HOUR = 3600
DAY = 24 * HOUR


def local(epoch_s: float, zone: str = ZONE) -> str:
    return datetime.fromtimestamp(epoch_s, tz=ZoneInfo(zone)).strftime(TIME_FORMAT)


def epoch(local_text: str, zone: str = ZONE) -> int:
    return int(datetime.strptime(local_text, TIME_FORMAT).replace(tzinfo=ZoneInfo(zone)).timestamp())


def iso(epoch_s: float) -> str:
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).isoformat()


def navixy_error(code: int, http: int = 400, description: str = "error") -> httpx.Response:
    return httpx.Response(http, json={"success": False, "status": {"code": code, "description": description}})


class FakeNavixy:
    def __init__(self):
        self.zone = ZONE
        self.settings_answer: Optional[httpx.Response] = None  # overrides user/settings/read
        self.info_answer: Optional[httpx.Response] = None  # overrides user/get_info
        self.trackers: List[dict] = []
        self.points: Dict[str, List[dict]] = {}  # tracker id -> points as Navixy sends them (get_time local)
        self.failures: Dict[str, list] = {}  # tracker id or a path -> answers, the last one repeating
        self.limit: Dict[str, int] = {}  # tracker id -> at most this many points an answer, then limit_exceeded
        self.max_window: Optional[int] = None  # seconds: a longer window is answered with code 211
        self.hashes_issued: List[str] = []
        self.valid_hashes: set = set()
        self.logins = 0
        self.requests: List[httpx.Request] = []
        self.track_reads: List[tuple] = []  # (tracker id, from epoch s, to epoch s)
        self.now = NOW
        self.clock = 0.0
        self.time_runs_out_after: Optional[str] = None  # a tracker id: once it is read, the run's time is up
        self.clock_jumps_to = 10_000.0

    # Setting up

    def add_tracker(self, tracker_id, label="__default__", clone=False, blocked=False, **fields):
        entry = {"id": tracker_id, "label": f"Truck {tracker_id}" if label == "__default__" else label,
                 "clone": clone, "group_id": 0, "source": {"id": 9000 + int(tracker_id), "blocked": blocked},
                 **fields}
        self.trackers.append(entry)
        return entry

    def add_point(self, tracker_id, epoch_s, lat=-25.7, lng=28.2, **fields):
        point = {"get_time": local(epoch_s, self.zone), "lat": lat, "lng": lng, "alt": 1300, "heading": 90,
                 "speed": 40, "satellites": 9, "mileage": 1.5, "address": "Pretoria", "buffered": False,
                 "gsm_lbs": False, **fields}
        self.points.setdefault(str(tracker_id), []).append(point)
        return point

    def fail(self, key, *answers):
        """Answer `key` (a tracker id, or a path such as "tracker/list") with these, in turn, the last repeating.
        An answer is a Navixy status code, an (HTTP status, code) pair, an httpx.Response, an exception, or None
        (answer normally)."""
        self.failures[str(key)] = list(answers)

    def end_sessions(self):
        """iTrack ends every open session (code 4 from then on), as a logout or password change does."""
        self.valid_hashes.clear()

    # Answering

    def _failure(self, key) -> Optional[httpx.Response]:
        answers = self.failures.get(str(key))
        if not answers:
            return None
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if answer is None:
            return None
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, httpx.Response):
            return answer
        if isinstance(answer, tuple):
            http, code = answer
            return navixy_error(code, http)
        if answer == "end_session":
            self.end_sessions()
            return navixy_error(4)
        return navixy_error(answer, {208: 403, 211: 403, 15: 429}.get(answer, 400))

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        assert not request.url.query, f"a query string: {request.url}"
        assert request.method == "POST"
        path = request.url.path.lstrip("/")
        form = {key: values[0] for key, values in parse_qs(request.content.decode(), keep_blank_values=True).items()}
        if path == "user/auth":
            self.logins += 1
            if (failure := self._failure(path)) is not None:
                return failure
            if form.get("login") != LOGIN or form.get("password") != PASSWORD:
                return navixy_error(102, description="Wrong login or password")
            session_hash = f"HASH{len(self.hashes_issued) + 1:04d}c0ffee"
            self.hashes_issued.append(session_hash)
            self.valid_hashes.add(session_hash)
            return httpx.Response(200, json={"success": True, "hash": session_hash})
        assert "hash" not in form, "the session hash in a form body"
        authorization = request.headers.get("Authorization", "")
        if not authorization.startswith("NVX "):
            return navixy_error(3, description="Wrong user hash")
        if authorization[4:] not in self.valid_hashes:
            return navixy_error(4, description="User or API key not found or session ended")
        if path == "user/settings/read":
            if (failure := self._failure(path)) is not None:
                return failure
            settings = {"time_zone": self.zone, "locale": "en_ZA", "measurement_system": "metric"}
            return self.settings_answer or httpx.Response(200, json={"success": True, "settings": settings})
        if path == "user/get_info":
            if (failure := self._failure(path)) is not None:
                return failure
            return self.info_answer or httpx.Response(200, json={
                "success": True, "user_info": {"login": LOGIN, "time_zone": self.zone}})
        if path == "tracker/list":
            if (failure := self._failure(path)) is not None:
                return failure
            return httpx.Response(200, json={"success": True, "list": self.trackers})
        assert path == "track/read", path
        tracker_id = form["tracker_id"]
        start, end = epoch(form["from"], self.zone), epoch(form["to"], self.zone)
        self.track_reads.append((tracker_id, start, end))
        if tracker_id == self.time_runs_out_after:
            self.clock = self.clock_jumps_to
        if (failure := self._failure(tracker_id)) is not None:
            return failure
        if self.max_window is not None and end - start > self.max_window:
            return navixy_error(211, 403, "Requested time span is too big")
        points = sorted((point for point in self.points.get(tracker_id, [])
                         if isinstance(point.get("get_time"), str)
                         and start <= epoch(point["get_time"], self.zone) <= end),
                        key=lambda point: point["get_time"])
        # Points without a readable time are served too, as Navixy would send whatever it holds.
        points += [point for point in self.points.get(tracker_id, []) if not isinstance(point.get("get_time"), str)]
        limit = self.limit.get(tracker_id)
        clipped = limit is not None and len(points) > limit
        if clipped:
            points = points[:limit]  # the end of the window is cut (the plan's assumption)
        return httpx.Response(200, json={"success": True, "list": points, "limit_exceeded": clipped})


class InMemoryState:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = 1
        self.ttls[key] = ttl_seconds
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def get(self, integration, source_id):
        return self.values.get((str(integration.id), "pull_observations", source_id))

    def tracker(self, integration, tracker_id):
        return self.get(integration, f"tracker:{tracker_id}") or {}

    async def set_tracker(self, integration, tracker_id, **state):
        await self.set_state(str(integration.id), "pull_observations", state, source_id=f"tracker:{tracker_id}")
