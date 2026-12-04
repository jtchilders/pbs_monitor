"""
Tests for the authenticated read-only agent API (``/agent/v1``).

Exercises the real ``create_app()`` against a temporary SQLite database file.
Requests are driven straight through the ASGI interface (no httpx/TestClient
dependency, matching the rest of the suite) and no lifespan events are sent,
so the dashboard's cache pre-warm task never starts.

Covers:
  - fail-closed behaviour when PBS_MONITOR_AGENT_API_TOKEN is unset/blank (503)
  - missing / malformed / wrong bearer tokens (401), checked before params
  - constant-time token comparison
  - GET /agent/v1/jobs envelope, filtering, ordering and pagination
  - range / limit / offset bounds validation (422)
  - explicit field allow-list (no argv, cwd, environment, raw PBS payload)
  - request logging without Authorization header or token values
  - read-only surface (no write methods, nothing else under /agent/v1)
  - existing unauthenticated dashboard routes are unaffected
"""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlencode

import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import sessionmaker

from pbs_monitor.database.models import Base, Job, JobState
from pbs_monitor.web import agent_api
from pbs_monitor.web.server import create_app


TOKEN = "test-agent-token-0123456789abcdef"
TOKEN_ENV = "PBS_MONITOR_AGENT_API_TOKEN"
AGENT_LOGGER = "pbs_monitor.web.agent_api"

# Fixed reference instant so range assertions are deterministic.
T0 = datetime(2026, 11, 15, 12, 0, 0, tzinfo=timezone.utc)

# Markers planted in sensitive raw PBS attributes; none may ever be returned.
SECRET_ENV = "SECRET_ENV_VALUE_do_not_leak"
SECRET_ARGV = "--password=SECRET_ARGV_do_not_leak"
SECRET_CWD = "/home/alice/SECRET_CWD_do_not_leak"
HUGE_EXEC_NODE = "+".join(f"x3001c0s{i}b0n0/0*64" for i in range(2000))

EXPECTED_ITEM_FIELDS = {
    "job_id",
    "job_name",
    "owner",
    "project",
    "allocation_type",
    "queue",
    "state",
    "nodes",
    "total_cores",
    "walltime",
    "submit_time",
    "start_time",
    "end_time",
    "queue_time_seconds",
    "actual_runtime_seconds",
    "occupied_seconds",
    "exit_status",
    "outcome_class",
    "run_count",
    "last_updated",
}


# ── helpers ───────────────────────────────────────────────────────────────────

def _request(
    app,
    path: str,
    params: Optional[Dict[str, object]] = None,
    headers: Optional[Dict[str, str]] = None,
    method: str = "GET",
) -> Tuple[int, Dict[str, str], bytes]:
    """Send one HTTP request through the ASGI app and collect the response."""
    query = urlencode(params or {})
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": query.encode(),
        "headers": [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()],
        "client": ("127.0.0.1", 50000),
        "server": ("127.0.0.1", 18991),
    }
    messages: List[dict] = []

    async def receive() -> dict:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict) -> None:
        messages.append(message)

    asyncio.run(app(scope, receive, send))

    start = next(m for m in messages if m["type"] == "http.response.start")
    body = b"".join(m.get("body", b"") for m in messages if m["type"] == "http.response.body")
    resp_headers = {k.decode().lower(): v.decode() for k, v in start.get("headers", [])}
    return start["status"], resp_headers, body


def _auth(token: str = TOKEN) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _window(days: float = 7, end: datetime = T0) -> Dict[str, str]:
    """Return start/end query params for a window ending at ``end``."""
    return {"start": (end - timedelta(days=days)).isoformat(), "end": end.isoformat()}


def _job(job_id: str, owner: str, submit: datetime, **extra) -> Job:
    """Build a Job row; naive UTC timestamps match how SQLite stores them."""
    naive = submit.astimezone(timezone.utc).replace(tzinfo=None)
    fields = dict(
        job_id=job_id,
        job_name=f"name_{job_id}",
        owner=owner,
        project="ProjA",
        allocation_type="INCITE",
        queue="prod",
        state=JobState.FINISHED,
        nodes=2,
        total_cores=64,
        walltime="01:00:00",
        submit_time=naive,
        start_time=naive + timedelta(minutes=10),
        end_time=naive + timedelta(minutes=40),
        queue_time_seconds=600,
        actual_runtime_seconds=1800,
        occupied_seconds=1800,
        exit_status=0,
        outcome_class="success",
        run_count=1,
        execution_node=HUGE_EXEC_NODE,
        raw_pbs_data={
            "Variable_List": {"PBS_O_WORKDIR": SECRET_CWD, "API_KEY": SECRET_ENV},
            "Submit_arguments": SECRET_ARGV,
            "executable": "<jsdl-hpcpa:Executable>/bin/run</jsdl-hpcpa:Executable>",
            "argument_list": SECRET_ARGV,
            "Output_Path": f"polaris:{SECRET_CWD}/out.log",
        },
    )
    fields.update(extra)
    return Job(**fields)


# ── fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def db_path(tmp_path):
    """Seed a SQLite file with jobs inside and outside the default test window."""
    path = tmp_path / "agent_api.db"
    engine = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    session.add_all([
        _job("100.polaris-pbs-01", "alice", T0 - timedelta(days=1)),
        _job("101.polaris-pbs-01", "bob", T0 - timedelta(days=2)),
        _job("102.polaris-pbs-01", "alice", T0 - timedelta(days=3), state=JobState.RUNNING,
             end_time=None, exit_status=None, outcome_class=None),
        # Outside a 7-day window ending at T0.
        _job("103.polaris-pbs-01", "alice", T0 - timedelta(days=20)),
        # Exactly at T0: end bound is exclusive, so excluded from windows ending at T0.
        _job("104.polaris-pbs-01", "alice", T0),
    ])
    session.commit()
    session.close()
    engine.dispose()
    return path


@pytest.fixture
def app(db_path):
    config = SimpleNamespace(database=SimpleNamespace(url=f"sqlite:///{db_path}", schema="public"))
    return create_app(config)


@pytest.fixture
def token_env(monkeypatch):
    monkeypatch.setenv(TOKEN_ENV, TOKEN)


# ── server token configuration ────────────────────────────────────────────────

class TestServerTokenMissing:
    """The API must fail closed when the server has no token configured."""

    def test_unset_token_returns_503(self, app, monkeypatch):
        monkeypatch.delenv(TOKEN_ENV, raising=False)
        status, _, _ = _request(app, "/agent/v1/jobs", _window(), _auth())
        assert status == 503

    @pytest.mark.parametrize("blank", ["", "   ", "\t\n"])
    def test_blank_token_returns_503(self, app, monkeypatch, blank):
        monkeypatch.setenv(TOKEN_ENV, blank)
        status, _, _ = _request(app, "/agent/v1/jobs", _window(), _auth(blank or "x"))
        assert status == 503

    def test_unset_token_503_even_without_client_header(self, app, monkeypatch):
        monkeypatch.delenv(TOKEN_ENV, raising=False)
        status, _, _ = _request(app, "/agent/v1/jobs", _window())
        assert status == 503

    def test_token_is_read_at_request_time(self, app, monkeypatch):
        """Configuring the token after create_app() takes effect immediately."""
        monkeypatch.delenv(TOKEN_ENV, raising=False)
        assert _request(app, "/agent/v1/jobs", _window(), _auth())[0] == 503
        monkeypatch.setenv(TOKEN_ENV, TOKEN)
        assert _request(app, "/agent/v1/jobs", _window(), _auth())[0] == 200


# ── client authentication ─────────────────────────────────────────────────────

@pytest.mark.usefixtures("token_env")
class TestClientAuth:
    """Missing, malformed or wrong client credentials are rejected with 401."""

    def test_missing_header_returns_401(self, app):
        status, headers, body = _request(app, "/agent/v1/jobs", _window())
        assert status == 401
        assert headers.get("www-authenticate", "").lower().startswith("bearer")
        assert TOKEN.encode() not in body

    @pytest.mark.parametrize("value", [
        TOKEN,                       # no scheme
        f"Basic {TOKEN}",            # wrong scheme
        "Bearer",                    # scheme, no credentials
        "Bearer ",                   # scheme, empty credentials
        f"Bearer {TOKEN} extra",     # trailing junk
        f"Bearer{TOKEN}",            # no separator
        f"Token {TOKEN}",
    ])
    def test_malformed_header_returns_401(self, app, value):
        status, _, body = _request(app, "/agent/v1/jobs", _window(), {"Authorization": value})
        assert status == 401
        assert TOKEN.encode() not in body

    @pytest.mark.parametrize("wrong", [
        "wrong-token",
        TOKEN[:-1],                  # prefix of the real token
        TOKEN + "x",                 # real token plus a suffix
        TOKEN.upper(),
    ])
    def test_wrong_token_returns_401(self, app, wrong):
        status, _, body = _request(app, "/agent/v1/jobs", _window(), _auth(wrong))
        assert status == 401
        assert TOKEN.encode() not in body

    def test_non_ascii_token_returns_401_not_500(self, app):
        status, _, _ = _request(
            app, "/agent/v1/jobs", _window(),
            {"Authorization": "Bearer töken"},
        )
        assert status == 401

    def test_auth_checked_before_param_validation(self, app):
        """Unauthenticated callers get 401, not a 422 that reveals the schema."""
        status, _, _ = _request(app, "/agent/v1/jobs", {"limit": 1000}, _auth("wrong"))
        assert status == 401

    def test_bearer_scheme_is_case_insensitive(self, app):
        status, _, _ = _request(app, "/agent/v1/jobs", _window(), {"Authorization": f"bearer {TOKEN}"})
        assert status == 200

    def test_uses_constant_time_comparison(self, app, monkeypatch):
        calls = []
        real = agent_api.secrets.compare_digest

        def spy(a, b):
            calls.append((a, b))
            return real(a, b)

        monkeypatch.setattr(agent_api.secrets, "compare_digest", spy)
        assert _request(app, "/agent/v1/jobs", _window(), _auth())[0] == 200
        assert _request(app, "/agent/v1/jobs", _window(), _auth("nope"))[0] == 401
        assert len(calls) == 2


# ── successful requests ───────────────────────────────────────────────────────

@pytest.mark.usefixtures("token_env")
class TestJobsSuccess:

    def test_envelope_shape_and_defaults(self, app):
        status, headers, body = _request(app, "/agent/v1/jobs", _window(), _auth())
        assert status == 200
        assert headers["content-type"].startswith("application/json")
        data = json.loads(body)
        assert set(data) == {"items", "limit", "offset"}
        assert data["limit"] == agent_api.DEFAULT_LIMIT
        assert data["offset"] == 0
        assert isinstance(data["items"], list)

    def test_returns_jobs_in_window_newest_first(self, app):
        data = json.loads(_request(app, "/agent/v1/jobs", _window(), _auth())[2])
        ids = [item["job_id"] for item in data["items"]]
        # 103 is outside the window; 104 sits on the exclusive end bound.
        assert ids == ["100.polaris-pbs-01", "101.polaris-pbs-01", "102.polaris-pbs-01"]

    def test_start_bound_is_inclusive(self, app):
        params = {"start": (T0 - timedelta(days=1)).isoformat(), "end": T0.isoformat()}
        data = json.loads(_request(app, "/agent/v1/jobs", params, _auth())[2])
        assert [i["job_id"] for i in data["items"]] == ["100.polaris-pbs-01"]

    def test_owner_filter(self, app):
        params = {**_window(), "owner": "bob"}
        data = json.loads(_request(app, "/agent/v1/jobs", params, _auth())[2])
        assert [i["job_id"] for i in data["items"]] == ["101.polaris-pbs-01"]
        assert all(i["owner"] == "bob" for i in data["items"])

    def test_owner_filter_is_parameterized(self, app):
        """SQL metacharacters in owner are treated as a literal value."""
        params = {**_window(), "owner": "alice' OR '1'='1"}
        status, _, body = _request(app, "/agent/v1/jobs", params, _auth())
        assert status == 200
        assert json.loads(body)["items"] == []

    def test_pagination(self, app):
        first = json.loads(_request(app, "/agent/v1/jobs", {**_window(), "limit": 2}, _auth())[2])
        second = json.loads(_request(app, "/agent/v1/jobs", {**_window(), "limit": 2, "offset": 2}, _auth())[2])
        assert first["limit"] == 2 and first["offset"] == 0
        assert second["limit"] == 2 and second["offset"] == 2
        assert [i["job_id"] for i in first["items"]] == ["100.polaris-pbs-01", "101.polaris-pbs-01"]
        assert [i["job_id"] for i in second["items"]] == ["102.polaris-pbs-01"]

    def test_only_start_bound_spans_max_window_forward(self, app):
        params = {"start": (T0 - timedelta(days=21)).isoformat()}
        data = json.loads(_request(app, "/agent/v1/jobs", params, _auth())[2])
        ids = {i["job_id"] for i in data["items"]}
        assert ids == {"100.polaris-pbs-01", "101.polaris-pbs-01", "102.polaris-pbs-01",
                       "103.polaris-pbs-01", "104.polaris-pbs-01"}

    def test_only_end_bound_spans_max_window_back(self, app):
        params = {"end": (T0 - timedelta(days=10)).isoformat()}
        data = json.loads(_request(app, "/agent/v1/jobs", params, _auth())[2])
        assert [i["job_id"] for i in data["items"]] == ["103.polaris-pbs-01"]

    def test_non_utc_offset_is_normalised(self, app):
        """A -05:00 window covering the same instants returns the same jobs."""
        tz = timezone(timedelta(hours=-5))
        params = {
            "start": (T0 - timedelta(days=7)).astimezone(tz).isoformat(),
            "end": T0.astimezone(tz).isoformat(),
        }
        data = json.loads(_request(app, "/agent/v1/jobs", params, _auth())[2])
        assert [i["job_id"] for i in data["items"]] == [
            "100.polaris-pbs-01", "101.polaris-pbs-01", "102.polaris-pbs-01"]

    def test_item_values(self, app):
        params = {**_window(), "owner": "alice", "limit": 1}
        item = json.loads(_request(app, "/agent/v1/jobs", params, _auth())[2])["items"][0]
        assert item["job_id"] == "100.polaris-pbs-01"
        assert item["job_name"] == "name_100.polaris-pbs-01"
        assert item["state"] == "FINISHED"
        assert item["queue"] == "prod"
        assert item["nodes"] == 2
        assert item["exit_status"] == 0
        assert item["outcome_class"] == "success"
        submit = datetime.fromisoformat(item["submit_time"].replace("Z", "+00:00"))
        assert submit.utcoffset() == timedelta(0)
        assert submit == T0 - timedelta(days=1)

    def test_running_job_has_null_end_fields(self, app):
        params = {**_window(), "owner": "alice"}
        items = json.loads(_request(app, "/agent/v1/jobs", params, _auth())[2])["items"]
        running = next(i for i in items if i["job_id"] == "102.polaris-pbs-01")
        assert running["state"] == "RUNNING"
        assert running["end_time"] is None
        assert running["exit_status"] is None


# ── bounds validation ─────────────────────────────────────────────────────────

@pytest.mark.usefixtures("token_env")
class TestJobsValidation:

    def test_requires_a_range_bound(self, app):
        status, _, _ = _request(app, "/agent/v1/jobs", {}, _auth())
        assert status == 422

    def test_requires_a_range_bound_even_with_owner(self, app):
        status, _, _ = _request(app, "/agent/v1/jobs", {"owner": "alice"}, _auth())
        assert status == 422

    def test_rejects_range_longer_than_31_days(self, app):
        status, _, _ = _request(app, "/agent/v1/jobs", _window(days=31, end=T0 + timedelta(seconds=1)), _auth())
        assert status == 200  # sanity: exactly 31 days is allowed
        params = {"start": (T0 - timedelta(days=31, seconds=1)).isoformat(), "end": T0.isoformat()}
        status, _, _ = _request(app, "/agent/v1/jobs", params, _auth())
        assert status == 422

    def test_rejects_end_before_start(self, app):
        params = {"start": T0.isoformat(), "end": (T0 - timedelta(hours=1)).isoformat()}
        status, _, _ = _request(app, "/agent/v1/jobs", params, _auth())
        assert status == 422

    def test_rejects_end_equal_to_start(self, app):
        params = {"start": T0.isoformat(), "end": T0.isoformat()}
        status, _, _ = _request(app, "/agent/v1/jobs", params, _auth())
        assert status == 422

    @pytest.mark.parametrize("bad", ["yesterday", "2026-13-01T00:00:00Z", "1' OR 1=1"])
    def test_rejects_unparseable_datetimes(self, app, bad):
        status, _, _ = _request(app, "/agent/v1/jobs", {"start": bad}, _auth())
        assert status == 422

    @pytest.mark.parametrize("limit", [0, -1, 101, 1000])
    def test_rejects_out_of_range_limit(self, app, limit):
        status, _, _ = _request(app, "/agent/v1/jobs", {**_window(), "limit": limit}, _auth())
        assert status == 422

    @pytest.mark.parametrize("limit", [1, 100])
    def test_accepts_limit_bounds(self, app, limit):
        status, _, body = _request(app, "/agent/v1/jobs", {**_window(), "limit": limit}, _auth())
        assert status == 200
        assert json.loads(body)["limit"] == limit

    def test_rejects_negative_offset(self, app):
        status, _, _ = _request(app, "/agent/v1/jobs", {**_window(), "offset": -1}, _auth())
        assert status == 422

    def test_rejects_offset_above_max(self, app):
        params = {**_window(), "offset": agent_api.MAX_OFFSET + 1}
        status, _, _ = _request(app, "/agent/v1/jobs", params, _auth())
        assert status == 422

    @pytest.mark.parametrize("params", [
        {"start": "0001-01-01T00:00:00+05:00"},   # UTC conversion underflows
        {"end": "0001-01-02T00:00:00+00:00"},     # end - 31 days underflows
        {"start": "9999-12-31T00:00:00+00:00"},
    ])
    def test_extreme_datetimes_rejected_not_500(self, app, params):
        status, _, _ = _request(app, "/agent/v1/jobs", params, _auth())
        assert status == 422

    def test_rejects_overlong_owner(self, app):
        status, _, _ = _request(app, "/agent/v1/jobs", {**_window(), "owner": "a" * 51}, _auth())
        assert status == 422

    def test_rejects_empty_owner(self, app):
        status, _, _ = _request(app, "/agent/v1/jobs", {**_window(), "owner": ""}, _auth())
        assert status == 422


# ── field exclusion ───────────────────────────────────────────────────────────

@pytest.mark.usefixtures("token_env")
class TestFieldExclusion:

    def test_items_expose_exactly_the_allow_listed_fields(self, app):
        items = json.loads(_request(app, "/agent/v1/jobs", _window(), _auth())[2])["items"]
        assert items
        for item in items:
            assert set(item) == EXPECTED_ITEM_FIELDS

    def test_schema_matches_allow_list(self):
        model = agent_api.AgentJob
        fields = getattr(model, "model_fields", None) or model.__fields__  # pydantic v2 / v1
        assert set(fields) == EXPECTED_ITEM_FIELDS

    @pytest.mark.parametrize("forbidden", [
        "raw_pbs_data", "execution_node", "Variable_List", "Submit_arguments",
        "argument_list", "executable", "argv", "cwd", "environment", "env",
        "Output_Path", "memory", "priority",
    ])
    def test_forbidden_fields_absent(self, app, forbidden):
        items = json.loads(_request(app, "/agent/v1/jobs", _window(), _auth())[2])["items"]
        assert all(forbidden not in item for item in items)

    def test_sensitive_values_never_serialised(self, app):
        body = _request(app, "/agent/v1/jobs", _window(), _auth())[2].decode()
        for marker in (SECRET_ENV, SECRET_ARGV, SECRET_CWD, "x3001c0s1999b0n0"):
            assert marker not in body


# ── request logging ───────────────────────────────────────────────────────────

class TestRequestLogging:

    def _agent_records(self, caplog) -> List[str]:
        return [r.getMessage() for r in caplog.records if r.name == AGENT_LOGGER]

    def test_logs_success_with_item_count(self, app, token_env, caplog):
        caplog.set_level(logging.DEBUG)
        _request(app, "/agent/v1/jobs", {**_window(), "owner": "alice"}, _auth())
        records = self._agent_records(caplog)
        assert len(records) == 1
        msg = records[0]
        assert "method=GET" in msg
        assert "path=/agent/v1/jobs" in msg
        assert "status=200" in msg
        assert "items=2" in msg
        assert "duration_ms=" in msg

    def test_logs_auth_failure_without_item_count(self, app, token_env, caplog):
        caplog.set_level(logging.DEBUG)
        _request(app, "/agent/v1/jobs", _window(), _auth("wrong-guess-token"))
        records = self._agent_records(caplog)
        assert len(records) == 1
        assert "status=401" in records[0]
        assert "items=" not in records[0]

    def test_logs_503_when_unconfigured(self, app, monkeypatch, caplog):
        monkeypatch.delenv(TOKEN_ENV, raising=False)
        caplog.set_level(logging.DEBUG)
        _request(app, "/agent/v1/jobs", _window(), _auth())
        assert any("status=503" in m for m in self._agent_records(caplog))

    def test_never_logs_token_or_authorization(self, app, token_env, caplog):
        caplog.set_level(logging.DEBUG)
        _request(app, "/agent/v1/jobs", _window(), _auth())
        _request(app, "/agent/v1/jobs", _window(), _auth("wrong-guess-token"))
        _request(app, "/agent/v1/jobs", {"limit": 0}, _auth())
        text = caplog.text
        assert TOKEN not in text
        assert "wrong-guess-token" not in text
        assert "Bearer" not in text
        assert "authorization" not in text.lower()

    def test_query_string_not_logged(self, app, token_env, caplog):
        caplog.set_level(logging.DEBUG)
        _request(app, "/agent/v1/jobs", {**_window(), "owner": "carol_private"}, _auth())
        assert "carol_private" not in caplog.text

    def test_dashboard_routes_not_logged_by_agent_logger(self, app, caplog):
        caplog.set_level(logging.DEBUG)
        _request(app, "/api/user/nobody/jobs")
        assert self._agent_records(caplog) == []


# ── query timeout guard ───────────────────────────────────────────────────────

class TestStatementTimeout:

    def test_noop_on_sqlite(self, db_path):
        engine = create_engine(f"sqlite:///{db_path}")
        session = sessionmaker(bind=engine)()
        try:
            assert agent_api.apply_statement_timeout(session) is False
        finally:
            session.close()
            engine.dispose()

    def test_sets_transaction_local_timeout_on_postgres(self):
        executed = []

        class FakeSession:
            def get_bind(self):
                return SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

            def execute(self, stmt):
                executed.append(stmt)

        assert agent_api.apply_statement_timeout(FakeSession()) is True
        assert len(executed) == 1
        compiled = executed[0].compile(
            dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True})
        sql = str(compiled)
        assert "set_config" in sql
        assert "'statement_timeout'" in sql
        assert f"'{agent_api.STATEMENT_TIMEOUT_MS}'" in sql
        assert "true" in sql.lower()


# ── read-only surface and existing behaviour ──────────────────────────────────

@pytest.mark.usefixtures("token_env")
class TestSurface:

    @pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
    def test_write_methods_not_allowed(self, app, method):
        status, _, _ = _request(app, "/agent/v1/jobs", _window(), _auth(), method=method)
        assert status == 405

    @staticmethod
    def _http_routes(routes, prefix: str = ""):
        """Yield (path, methods) for real route objects, descending into
        include_router wrappers (newer FastAPI keeps them as pathless objects)."""
        for route in routes:
            path = getattr(route, "path", None)
            if path is not None:
                yield prefix + path, tuple(sorted(getattr(route, "methods", None) or ()))
                continue
            router = getattr(route, "original_router", None)
            context = getattr(route, "include_context", None)
            assert router is not None and context is not None, (
                f"unrecognised route object {type(route).__name__}"
            )
            yield from TestSurface._http_routes(
                router.routes, prefix + getattr(context, "prefix", "")
            )

    def test_only_jobs_route_under_agent_prefix(self, app):
        agent_routes = sorted(
            (path, methods)
            for path, methods in self._http_routes(app.routes)
            if path.startswith("/agent/")
        )
        assert agent_routes == [("/agent/v1/jobs", ("GET",))]

    def test_dashboard_route_still_unauthenticated(self, app, monkeypatch):
        monkeypatch.delenv(TOKEN_ENV, raising=False)
        status, _, body = _request(app, "/api/user/nobody/jobs")
        assert status == 200
        assert json.loads(body) == {"total": 0, "jobs": []}
