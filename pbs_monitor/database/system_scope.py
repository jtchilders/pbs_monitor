"""Per-system session scoping for the combined multi-cluster database.

The shared Hermes PostgreSQL database holds rows from several clusters
(``aurora``, ``polaris``).  Every writer (applier) and every dashboard instance
serves exactly one cluster.  Rather than threading a ``system`` argument
through hundreds of repository and dashboard queries, a session factory is
*scoped* once:

* every ORM SELECT touching a system-tagged model gets
  ``WHERE <model>.system = :system`` (``with_loader_criteria``), and
* every new or modified system-tagged object is stamped with the scope's
  system before flush, so inserts can never land unattributed.

Raw ``text()`` SQL bypasses ORM criteria and must filter explicitly.

When no system is configured (single-cluster login-node databases) nothing is
installed and behaviour is unchanged.
"""
from __future__ import annotations

from typing import Optional

from sqlalchemy import event
from sqlalchemy.orm import with_loader_criteria

from .models import (
    DataCollectionLog, HistoryReconciliationLog, Job, Node, NodeSnapshot, Queue,
    QueueSnapshot, Reservation, ReservationHistory, ReservationUtilization,
    SystemSnapshot,
)

# Models carrying a ``system`` column.  JobHistory is deliberately absent: it
# is reached through globally unique job_id and has no system column.
SCOPED_MODELS = (
    Job, Queue, QueueSnapshot, Node, NodeSnapshot, SystemSnapshot, Reservation,
    ReservationHistory, ReservationUtilization, DataCollectionLog,
    HistoryReconciliationLog,
)

# Supporting tables (everything except jobs) use '' rather than NULL for
# "unattributed" because system is part of the queues/nodes primary keys.
UNATTRIBUTED = ""


def session_system(session) -> Optional[str]:
    """The cluster a session is scoped to, or None (unscoped)."""
    return (getattr(session, "info", None) or {}).get("pbs_system")


def sql_system_filter(session, column: str = "system", prefix: str = "AND"):
    """``(" AND system = :pbs_system", {"pbs_system": ...})`` for raw SQL.

    Returns ``("", {})`` for an unscoped (single-cluster) session.
    """
    system = session_system(session)
    if not system:
        return "", {}
    return f" {prefix} {column} = :pbs_system", {"pbs_system": system}


def install_system_scope(session_factory, system: Optional[str]) -> None:
    """Scope every session from ``session_factory`` to one cluster.

    No-op when ``system`` is falsy.
    """
    if not system:
        return
    if getattr(session_factory, "_pbs_system_scope", None) == system:
        return  # idempotent
    session_factory._pbs_system_scope = system
    # Raw SQL / Core statements bypass ORM criteria; they read the scope here.
    info = dict(session_factory.kw.get("info") or {})
    info["pbs_system"] = system
    session_factory.kw["info"] = info

    criteria = [with_loader_criteria(m, m.system == system, include_aliases=True)
                for m in SCOPED_MODELS]

    @event.listens_for(session_factory, "do_orm_execute")
    def _scope_to_system(state):
        if state.is_column_load or state.is_relationship_load:
            return
        if state.is_select or state.is_update or state.is_delete:
            # ORM bulk UPDATE/DELETE honour loader criteria too, so a scoped
            # session can never modify another cluster's rows.
            state.statement = state.statement.options(*criteria)

    @event.listens_for(session_factory, "before_flush")
    def _stamp_system(session, flush_context, instances):
        for obj in list(session.new) + list(session.dirty):
            if isinstance(obj, SCOPED_MODELS):
                current = obj.system
                if current in (None, UNATTRIBUTED):
                    obj.system = system
                elif current != system:
                    raise ValueError(
                        f"refusing to write {type(obj).__name__} for system "
                        f"{current!r} from a session scoped to {system!r}")
