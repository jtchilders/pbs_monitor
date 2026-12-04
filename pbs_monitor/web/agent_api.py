"""
Authenticated read-only API for management agents, mounted at ``/agent/v1``.

Every route requires ``Authorization: Bearer <token>`` matching the
``PBS_MONITOR_AGENT_API_TOKEN`` environment variable, which is read on every
request. When the variable is unset or blank the API fails closed with 503.
The existing dashboard routes are not affected.

The surface is deliberately small: one bounded, paginated job listing that
returns an explicit allow-list of job metadata. There is no raw SQL, no
generic query endpoint and no write endpoint. See
``docs/user/agent-api.md`` for the operator guide.
"""

import logging
import os
import secrets
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterator, List, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from pbs_monitor.database.models import Job

TOKEN_ENV_VAR = "PBS_MONITOR_AGENT_API_TOKEN"
PREFIX = "/agent/v1"

MAX_WINDOW = timedelta(days=31)
DEFAULT_LIMIT = 50
MAX_LIMIT = 100
MAX_OFFSET = 1_000_000
OWNER_MAX_LENGTH = 50  # Job.owner is String(50)

# Per-transaction Postgres statement_timeout for agent queries.
STATEMENT_TIMEOUT_MS = 5000

logger = logging.getLogger(__name__)

# Scope key holding a mutable dict shared between the logging middleware and
# the endpoint, so the endpoint can report how many items it returned.
_LOG_CONTEXT_KEY = "pbs_monitor.agent_log"


# ---------------------------------------------------------------------------
# Response schemas
# ---------------------------------------------------------------------------

class AgentJob(BaseModel):
    """Job metadata exposed to agents. Adding a field here exposes it."""

    job_id: str
    job_name: Optional[str] = None
    owner: Optional[str] = None
    project: Optional[str] = None
    allocation_type: Optional[str] = None
    queue: Optional[str] = None
    state: Optional[str] = None
    nodes: Optional[int] = None
    total_cores: Optional[int] = None
    walltime: Optional[str] = None
    submit_time: Optional[datetime] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    queue_time_seconds: Optional[int] = None
    actual_runtime_seconds: Optional[int] = None
    occupied_seconds: Optional[int] = None
    exit_status: Optional[int] = None
    outcome_class: Optional[str] = None
    run_count: Optional[int] = None
    last_updated: Optional[datetime] = None


class AgentJobsPage(BaseModel):
    """Paginated envelope returned by ``GET /agent/v1/jobs``."""

    items: List[AgentJob]
    limit: int
    offset: int


# Columns fetched for AgentJob. Selecting explicit columns (rather than whole
# Job rows) keeps raw_pbs_data and execution_node out of the query entirely.
_JOB_COLUMNS = (
    Job.job_id, Job.job_name, Job.owner, Job.project, Job.allocation_type,
    Job.queue, Job.state, Job.nodes, Job.total_cores, Job.walltime,
    Job.submit_time, Job.start_time, Job.end_time, Job.queue_time_seconds,
    Job.actual_runtime_seconds, Job.occupied_seconds, Job.exit_status,
    Job.outcome_class, Job.run_count, Job.last_updated,
)


# ---------------------------------------------------------------------------
# Authentication
# ---------------------------------------------------------------------------

def _configured_token() -> Optional[str]:
    """Return the server-side token, or None when unset or blank."""
    token = os.environ.get(TOKEN_ENV_VAR, "").strip()
    return token or None


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=401,
        detail="Missing or invalid bearer token",
        headers={"WWW-Authenticate": "Bearer"},
    )


def require_agent_token(request: Request) -> None:
    """Reject the request unless it carries the configured bearer token."""
    expected = _configured_token()
    if expected is None:
        raise HTTPException(status_code=503, detail="Agent API is not configured")

    scheme, sep, presented = request.headers.get("authorization", "").partition(" ")
    if (not sep or scheme.lower() != "bearer" or not presented
            or any(c.isspace() for c in presented)):
        raise _unauthorized()
    if not secrets.compare_digest(presented.encode("utf-8"), expected.encode("utf-8")):
        raise _unauthorized()


# ---------------------------------------------------------------------------
# Request logging
# ---------------------------------------------------------------------------

def _is_agent_path(path: str) -> bool:
    return path == PREFIX or path.startswith(PREFIX + "/")


def _safe_path(path: str) -> str:
    """Make a request path safe to log (no control chars, bounded length)."""
    return "".join(c if c.isprintable() else "?" for c in path[:200])


class AgentRequestLogMiddleware:
    """ASGI middleware logging one line per ``/agent/v1`` request.

    Records method, path (without query string), status, duration and the
    returned item count when the endpoint reports one. Headers are never
    logged, so the Authorization header and token cannot leak here.
    """

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http" or not _is_agent_path(scope.get("path", "")):
            await self.app(scope, receive, send)
            return

        context = {"status": 500, "items": None}
        scope[_LOG_CONTEXT_KEY] = context
        started = time.perf_counter()

        async def send_wrapper(message) -> None:
            if message["type"] == "http.response.start":
                context["status"] = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            duration_ms = (time.perf_counter() - started) * 1000
            items = context["items"]
            logger.info(
                "agent_api request method=%s path=%s status=%d duration_ms=%.1f%s",
                scope.get("method", "?"),
                _safe_path(scope.get("path", "")),
                context["status"],
                duration_ms,
                f" items={items}" if items is not None else "",
            )


def _record_item_count(request: Request, count: int) -> None:
    context = request.scope.get(_LOG_CONTEXT_KEY)
    if isinstance(context, dict):
        context["items"] = count


# ---------------------------------------------------------------------------
# Query helpers
# ---------------------------------------------------------------------------

def apply_statement_timeout(db: Session) -> bool:
    """Bound agent queries with a transaction-local Postgres statement_timeout.

    Uses ``set_config(..., is_local => true)`` so the setting is discarded when
    the request's transaction ends and never leaks to pooled connections.
    SQLite has no per-statement timeout; there the query stays bounded by the
    31-day window and the 100-row limit. Returns True if a timeout was applied.
    """
    if db.get_bind().dialect.name != "postgresql":
        return False
    db.execute(select(func.set_config("statement_timeout", str(STATEMENT_TIMEOUT_MS), True)))
    return True


def _as_utc(dt: datetime) -> datetime:
    """Interpret naive datetimes as UTC and convert aware ones to UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _invalid(detail: str) -> HTTPException:
    return HTTPException(status_code=422, detail=detail)


def resolve_window(start: Optional[datetime],
                   end: Optional[datetime]) -> Tuple[datetime, datetime]:
    """Validate and complete a ``[start, end)`` submit-time window in UTC.

    At least one bound is required. A missing bound is filled so the window
    spans exactly MAX_WINDOW from the bound that was given.
    """
    if start is None and end is None:
        raise _invalid("At least one of 'start' or 'end' is required")
    try:
        start = _as_utc(start) if start is not None else None
        end = _as_utc(end) if end is not None else None
        if start is None:
            start = end - MAX_WINDOW
        elif end is None:
            end = start + MAX_WINDOW
    except OverflowError:
        raise _invalid("'start'/'end' out of supported range") from None
    if end <= start:
        raise _invalid("'end' must be after 'start'")
    if end - start > MAX_WINDOW:
        raise _invalid(f"Time range must not exceed {MAX_WINDOW.days} days")
    return start, end


def _to_item(row) -> AgentJob:
    def utc(dt: Optional[datetime]) -> Optional[datetime]:
        return _as_utc(dt) if dt is not None else None

    return AgentJob(
        job_id=row.job_id,
        job_name=row.job_name,
        owner=row.owner,
        project=row.project,
        allocation_type=row.allocation_type,
        queue=row.queue,
        state=row.state.name if row.state else None,
        nodes=row.nodes,
        total_cores=row.total_cores,
        walltime=row.walltime,
        submit_time=utc(row.submit_time),
        start_time=utc(row.start_time),
        end_time=utc(row.end_time),
        queue_time_seconds=row.queue_time_seconds,
        actual_runtime_seconds=row.actual_runtime_seconds,
        occupied_seconds=row.occupied_seconds,
        exit_status=row.exit_status,
        outcome_class=row.outcome_class,
        run_count=row.run_count,
        last_updated=utc(row.last_updated),
    )


# ---------------------------------------------------------------------------
# Router
# ---------------------------------------------------------------------------

def build_agent_router(get_db: Callable[[], Iterator[Session]]) -> APIRouter:
    """Build the ``/agent/v1`` router using the app's DB session dependency."""
    if _configured_token() is None:
        logger.warning("%s is not set; %s requests will return 503", TOKEN_ENV_VAR, PREFIX)

    # Router-level auth runs before query validation and before a DB session
    # is opened, so unauthenticated callers only ever see 401/503.
    router = APIRouter(prefix=PREFIX, dependencies=[Depends(require_agent_token)])

    @router.get("/jobs", response_model=AgentJobsPage)
    def list_jobs(
        request: Request,
        start: Optional[datetime] = Query(
            None, description="Inclusive lower bound on submit_time (ISO 8601; naive = UTC)"),
        end: Optional[datetime] = Query(
            None, description="Exclusive upper bound on submit_time (ISO 8601; naive = UTC)"),
        owner: Optional[str] = Query(
            None, min_length=1, max_length=OWNER_MAX_LENGTH, description="Exact job owner"),
        limit: int = Query(DEFAULT_LIMIT, ge=1, le=MAX_LIMIT),
        offset: int = Query(0, ge=0, le=MAX_OFFSET),
        db: Session = Depends(get_db),
    ) -> AgentJobsPage:
        """List jobs submitted in a bounded UTC window, newest first."""
        window_start, window_end = resolve_window(start, end)
        apply_statement_timeout(db)

        query = db.query(*_JOB_COLUMNS).filter(
            Job.submit_time >= window_start,
            Job.submit_time < window_end,
        )
        if owner is not None:
            query = query.filter(Job.owner == owner)
        rows = (
            query.order_by(Job.submit_time.desc(), Job.job_id.desc())
            .offset(offset)
            .limit(limit)
            .all()
        )

        items = [_to_item(row) for row in rows]
        _record_item_count(request, len(items))
        return AgentJobsPage(items=items, limit=limit, offset=offset)

    return router
