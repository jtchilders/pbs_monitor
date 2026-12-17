"""
Database repositories for PBS Monitor

Provides data access layer for database operations.
"""

from typing import Iterable, List, Optional, Dict, Any, Union, TYPE_CHECKING
from datetime import datetime, timedelta, timezone
from sqlalchemy import desc, func, and_, or_
from sqlalchemy.orm import Session
import logging

from .connection import DatabaseManager
from .models import (
    Job, Queue, Node, JobHistory, QueueSnapshot, NodeSnapshot,
    SystemSnapshot, DataCollectionLog, JobState, QueueState,
    NodeState, DataCollectionStatus, Reservation, ReservationHistory,
    ReservationUtilization, ReservationState
)
from ..config import Config
from ..models.job import PBSJob

if TYPE_CHECKING:
    from ..history_reconciliation import ReconciliationResult

logger = logging.getLogger(__name__)


class BaseRepository:
    """Base repository class with common functionality"""
    
    def __init__(self, config: Optional[Config] = None):
        self.config = config or Config()
        self._db_manager = DatabaseManager(self.config)
    
    def get_session(self) -> Session:
        """Get database session"""
        return self._db_manager.get_session()


class JobRepository(BaseRepository):
    """Repository for job-related database operations"""
    
    def create_or_update_job(self, job_data: Dict[str, Any]) -> Job:
        """Create or update a Job from a dict and return the Job instance."""
        with self.get_session() as session:
            job = session.query(Job).filter(Job.job_id == job_data.get('job_id')).first()
            if not job:
                job = Job(job_id=job_data.get('job_id'))
                session.add(job)
            for key, value in job_data.items():
                if hasattr(job, key):
                    setattr(job, key, value)
            # Calculate derived fields where possible
            try:
                job.calculate_derived_fields()
            except Exception:
                pass
            session.commit()
            session.refresh(job)
            # Detach to avoid DetachedInstanceError on access
            session.expunge(job)
            return job
    
    def get_job_by_id(self, job_id: str) -> Optional[Job]:
        """Get job by ID"""
        with self.get_session() as session:
            job = session.query(Job).filter(Job.job_id == job_id).first()
            if job:
                # Force loading of all attributes to avoid detached instance issues
                session.expunge(job)
            return job
    
    def get_active_jobs(self) -> List[Job]:
        """Get all active jobs (running, queued, held, etc. - excluding completed states)"""
        with self.get_session() as session:
            jobs = session.query(Job).filter(
                Job.state.in_([JobState.RUNNING, JobState.QUEUED, JobState.HELD, 
                              JobState.WAITING, JobState.TRANSITIONING, JobState.EXITING, JobState.SUSPENDED])
            ).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return jobs
    
    def get_jobs_by_user(self, user: str) -> List[Job]:
        """Get jobs for specific user"""
        with self.get_session() as session:
            jobs = session.query(Job).filter(Job.owner == user).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return jobs
    
    def mark_job_as_unknown_end(self, job_id: str) -> bool:
        """Mark a job as UNKNOWN_END state with final_state_recorded=True"""
        with self.get_session() as session:
            job = session.query(Job).filter(Job.job_id == job_id).first()
            if job:
                job.state = JobState.UNKNOWN_END
                job.final_state_recorded = True
                # Estimate end_time as last_updated (last time job was seen in PBS)
                # so utilization plots can include this job's contribution.
                if job.end_time is None and job.last_updated is not None:
                    job.end_time = job.last_updated
                job.last_updated = func.now()
                session.commit()
                return True
            return False
    
    def get_jobs_by_queue(self, queue: str) -> List[Job]:
        """Get jobs in specific queue"""
        with self.get_session() as session:
            jobs = session.query(Job).filter(Job.queue == queue).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return jobs
    
    def get_jobs_by_state(self, state: JobState) -> List[Job]:
        """Get jobs in specific state"""
        with self.get_session() as session:
            jobs = session.query(Job).filter(Job.state == state).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return jobs
    
    def get_historical_jobs(self, user: Optional[str] = None, days: int = 30) -> List[Job]:
        """Get historical jobs from database"""
        cutoff_date = datetime.now(timezone.utc) - timedelta(days=days)
        with self.get_session() as session:
            query = session.query(Job).filter(Job.last_updated >= cutoff_date)
            if user:
                query = query.filter(Job.owner == user)
            jobs = query.all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return jobs
    
    def add_job(self, job: Job) -> Job:
        """Add new job to database"""
        with self.get_session() as session:
            session.add(job)
            session.commit()
            return job
    
    def upsert_jobs(self, jobs: List[Job]) -> None:
        """Insert or update jobs in database"""
        with self.get_session() as session:
            for job in jobs:
                existing = session.query(Job).filter(Job.job_id == job.job_id).first()
                if existing:
                    # Update existing job
                    for attr, value in job.__dict__.items():
                        if not attr.startswith('_'):
                            setattr(existing, attr, value)
                else:
                    # Add new job
                    session.add(job)
            session.commit()
    
    def update_job(self, job: Job) -> Job:
        """Update existing job"""
        with self.get_session() as session:
            session.merge(job)
            session.commit()
            return job
    
    def delete_job(self, job_id: str) -> bool:
        """Delete job by ID"""
        with self.get_session() as session:
            job = session.query(Job).filter(Job.job_id == job_id).first()
            if job:
                session.delete(job)
                session.commit()
                return True
            return False
    
    def get_job_history(self, job_id: str) -> List[JobHistory]:
        """Get history entries for a job"""
        with self.get_session() as session:
            records = session.query(JobHistory).filter(
                JobHistory.job_id == job_id
            ).order_by(JobHistory.timestamp).all()
            # Detach records so attributes are accessible after session closes
            for rec in records:
                session.expunge(rec)
            return records
    
    def add_job_history(self, job_history: "Union[JobHistory, str]", state: Optional[JobState] = None) -> JobHistory:
        """Add job history entry. Accepts either a JobHistory or (job_id, state)."""
        with self.get_session() as session:
            if isinstance(job_history, JobHistory):
                hist = job_history
            else:
                hist = JobHistory(job_id=job_history, state=state)
            session.add(hist)
            session.commit()
            session.refresh(hist)
            session.expunge(hist)
            return hist

    def get_job_statistics(self) -> Dict[str, Any]:
        """Return simple aggregate statistics across all jobs."""
        with self.get_session() as session:
            total_jobs = session.query(func.count(Job.job_id)).scalar() or 0
            counts = {
                f"{st.value}_count": session.query(func.count(Job.job_id)).filter(Job.state == st).scalar() or 0
                for st in JobState
            }
            active_jobs = session.query(func.count(Job.job_id)).filter(Job.state.in_([JobState.RUNNING, JobState.QUEUED, JobState.HELD])).scalar() or 0
            return {
                'total_jobs': total_jobs,
                'active_jobs': active_jobs,
                **counts,
            }
    
    def add_job_history_batch(self, job_histories: List[JobHistory]) -> None:
        """Add multiple job history entries"""
        with self.get_session() as session:
            session.add_all(job_histories)
            session.commit()
    
    def get_latest_job_states(self, job_ids: Optional[Iterable[str]] = None
                              ) -> Dict[str, 'JobStateInfo']:
        """Latest job_history state per job.

        ``job_ids`` restricts the lookup to those jobs (queried in chunks).
        Without it every job in the database is loaded, which is unbounded on
        a long-lived or combined multi-cluster database; callers on the
        collection path must pass the current snapshot's job ids.
        """
        if job_ids is None:
            return self._latest_job_states_for(None)
        ids = list(dict.fromkeys(job_ids))
        result: Dict[str, 'JobStateInfo'] = {}
        for i in range(0, len(ids), 5000):
            result.update(self._latest_job_states_for(ids[i:i + 5000]))
        return result

    def _latest_job_states_for(self, job_ids: Optional[List[str]]) -> Dict[str, 'JobStateInfo']:
        from ..data_collector import JobStateInfo  # Import here to avoid circular import

        if job_ids is not None and not job_ids:
            return {}
        with self.get_session() as session:
            base = session.query(
                JobHistory.job_id,
                JobHistory.state,
                JobHistory.priority,
                JobHistory.execution_node,
                JobHistory.queue,
                JobHistory.timestamp,
                func.row_number().over(
                    partition_by=JobHistory.job_id,
                    order_by=JobHistory.timestamp.desc()
                ).label('rn')
            )
            if job_ids is not None:
                base = base.filter(JobHistory.job_id.in_(job_ids))
            subquery = base.subquery()

            # Get only the most recent entries (rn = 1)
            latest_entries = session.query(subquery).filter(subquery.c.rn == 1).all()
            
            # Convert to JobStateInfo objects
            result = {}
            for entry in latest_entries:
                # Convert database JobState enum to PBSJob JobState enum
                from ..models.job import JobState as PBSJobState
                pbs_state = PBSJobState(entry.state.value)
                
                result[entry.job_id] = JobStateInfo(
                    state=pbs_state,
                    priority=entry.priority or 0,
                    execution_node=entry.execution_node,
                    queue=entry.queue or ''
                )
            
            return result
    
    def get_user_job_statistics(self, user: str, days: int = 30) -> Dict[str, Any]:
        """Get job statistics for a user"""
        cutoff_date = datetime.now(timezone.utc) - timedelta(days=days)
        with self.get_session() as session:
            # Get basic counts
            total_jobs = session.query(Job).filter(
                and_(Job.owner == user, Job.submit_time >= cutoff_date)
            ).count()
            
            completed_jobs = session.query(Job).filter(
                and_(Job.owner == user, Job.submit_time >= cutoff_date,
                     Job.state.in_([JobState.COMPLETED, JobState.FINISHED]))
            ).count()
            
            failed_jobs = session.query(Job).filter(
                and_(Job.owner == user, Job.submit_time >= cutoff_date,
                     Job.exit_status.isnot(None), Job.exit_status != 0)
            ).count()
            
            # Get average runtimes
            avg_runtime = session.query(func.avg(
                func.extract('epoch', Job.end_time - Job.start_time) / 60
            )).filter(
                and_(Job.owner == user, Job.submit_time >= cutoff_date,
                     Job.start_time.isnot(None), Job.end_time.isnot(None))
            ).scalar()
            
            return {
                'total_jobs': total_jobs,
                'completed_jobs': completed_jobs,
                'failed_jobs': failed_jobs,
                'success_rate': (completed_jobs / total_jobs * 100) if total_jobs > 0 else 0,
                'avg_runtime_minutes': avg_runtime or 0,
                'period_days': days
            }
    
    def get_recent_jobs(self, limit: int = 100) -> List[Job]:
        """Get recent jobs"""
        with self.get_session() as session:
            jobs = session.query(Job).order_by(desc(Job.last_updated)).limit(limit).all()
            session.expunge_all()
            return jobs

    # ------------------------------------------------------------------
    # History reconciliation bulk operations
    # ------------------------------------------------------------------

    def fetch_states_for_ids(self, job_ids: set, chunk_size: int = 500) -> Dict[str, str]:
        """Return {job_id: state_value} for the given set of job IDs.

        Uses chunked IN queries so large sets don't exceed SQL parameter
        limits on SQLite or PostgreSQL. Missing IDs are simply absent from
        the returned dict.

        Parameters
        ----------
        job_ids:
            Set of job IDs to look up.
        chunk_size:
            Maximum number of IDs per IN-clause. Defaults to 500 which is
            safe for both SQLite and PostgreSQL. Callers can pass the
            reconciler batch_size to align chunking.

        This is a bulk read and performs zero per-job queries.
        """
        if not job_ids:
            return {}

        result: Dict[str, str] = {}
        chunk_size = max(1, chunk_size)
        job_ids_list = list(job_ids)

        with self.get_session() as session:
            for i in range(0, len(job_ids_list), chunk_size):
                chunk = job_ids_list[i:i + chunk_size]
                rows = (
                    session.query(Job.job_id, Job.state)
                    .filter(Job.job_id.in_(chunk))
                    .all()
                )
                for row in rows:
                    result[row.job_id] = row.state.value

        return result

    @staticmethod
    def _normalize_reconciliation_item(item: Any) -> Dict[str, Any]:
        """Normalize a reconciliation item to a plain dict.

        Accepts either a ``Job`` ORM object (as returned by
        ``JobConverter.to_database()``) or a plain ``dict`` (as used by
        existing unit tests and the dict-based API).

        For ORM objects, only mapped column values are copied — relationships,
        internal SQLAlchemy state, and non-column attributes are excluded.
        This is safe because ``apply_reconciliation_batch`` only needs the
        column values to build its INSERT/UPDATE statements.

        For dicts, the dict is returned as-is (no copy; callers must not
        mutate it after passing it in).
        """
        if isinstance(item, dict):
            return item
        # ORM object: extract mapped column values via SQLAlchemy inspection.
        # Using inspect() instead of __dict__ avoids copying internal SA state
        # (_sa_instance_state, lazy-loaded relationship proxies, etc.).
        try:
            from sqlalchemy import inspect as sa_inspect
            mapper = sa_inspect(type(item))
            result: Dict[str, Any] = {}
            for col in mapper.mapper.columns:
                result[col.key] = getattr(item, col.key, None)
            return result
        except Exception:
            # Fallback: if inspection fails, raise a clear error rather than
            # silently returning an empty dict that would produce bad SQL.
            raise TypeError(
                f"apply_reconciliation_batch: cannot normalize item of type "
                f"{type(item).__name__!r}. Expected a Job ORM object or a dict."
            )

    def apply_reconciliation_batch(
        self,
        to_insert: List[Any],
        to_repair: List[Any],
    ) -> Dict[str, int]:
        """Apply classified reconciliation results atomically.

        Writes are conditional to prevent races with normal collection:

        * **INSERT** uses INSERT OR IGNORE (SQLite) / INSERT ... ON CONFLICT DO
          NOTHING (PostgreSQL).  A job that appeared in the DB between
          classification and write is left intact.  Uses dialect-native
          conditional INSERT so the SELECT-then-INSERT race window is eliminated.

        * **UPDATE (repair)** is guarded by ``WHERE state = 'UNKNOWN_END'``
          via a bulk UPDATE that returns the number of rows actually changed.
          If the row transitioned to any other state, the update is a no-op.

        Accepts plain dicts with at minimum ``job_id`` and ``state`` keys;
        all other keys are written to matching ``Job`` columns if they exist.

        Returns
        -------
        dict with keys ``"inserted"`` and ``"repaired"`` reflecting actual
        rows written/updated, which may be less than len(to_insert) /
        len(to_repair) when races cause no-ops.
        """
        if not to_insert and not to_repair:
            return {"inserted": 0, "repaired": 0}

        actual_inserted = 0
        actual_repaired = 0

        with self.get_session() as session:
            # Use session.get_bind() rather than session.bind: in SQLAlchemy 2.x
            # the .bind attribute is deprecated and may return None on some
            # configurations (scoped_session, etc.).  get_bind() is the correct
            # API; it raises if the session is truly unbound, which is the right
            # fail-closed behaviour rather than silently defaulting to SQLite.
            dialect_name = session.get_bind().dialect.name

            # Validate dialect — project only supports PostgreSQL and SQLite.
            # Fail closed rather than silently applying SQLite dialect to an
            # unsupported engine (e.g. MySQL, MSSQL) which may not honour the
            # same ON CONFLICT semantics.
            if dialect_name not in ("postgresql", "sqlite"):
                raise ValueError(
                    f"Unsupported database dialect '{dialect_name}'. "
                    "apply_reconciliation_batch only supports 'postgresql' and 'sqlite'. "
                    "Add explicit support for new dialects rather than using a silent fallback."
                )

            from .system_scope import session_system
            scope_system = session_system(session)

            # --- Inserts (dialect-native conflict-do-nothing) ---
            for raw_item in to_insert:
                job_dict = self._normalize_reconciliation_item(raw_item)
                job_id = job_dict.get("job_id")
                if not job_id:
                    continue

                # Build a column-value mapping for all valid Job attributes.
                # Use Job.__table__.c membership (actual database columns) rather
                # than hasattr() which also matches relationships, methods,
                # and class attributes that are NOT columns (e.g. 'history',
                # 'is_active', 'calculate_derived_fields').  Passing those through
                # to an INSERT values dict would produce invalid SQL.
                _job_columns = {c.key for c in Job.__table__.c}
                col_values: Dict[str, Any] = {"job_id": job_id, "final_state_recorded": True}
                state_valid = False
                for key, value in job_dict.items():
                    if key == "job_id":
                        continue
                    if key == "state":
                        try:
                            col_values["state"] = JobState(value)
                            state_valid = True
                        except (ValueError, KeyError):
                            logger.warning(
                                "apply_reconciliation_batch: skipping job %s — "
                                "invalid state value %r cannot be mapped to JobState. "
                                "Row will not be inserted to avoid a NULL-state record.",
                                job_id, value,
                            )
                    elif key in _job_columns:
                        col_values[key] = value

                # Fail closed: refuse to insert a row without a valid state.
                # A NULL-state row is a data quality defect; skip the record instead.
                if not state_valid:
                    continue
                if scope_system:
                    # Core INSERT bypasses the flush-time stamp: attribute it
                    # to the scoped cluster regardless of the input payload.
                    col_values["system"] = scope_system

                if dialect_name == "postgresql":
                    from sqlalchemy.dialects.postgresql import insert as pg_insert
                    stmt = pg_insert(Job.__table__).values(**col_values)
                    stmt = stmt.on_conflict_do_nothing(index_elements=["job_id"])
                    result_proxy = session.execute(stmt)
                    actual_inserted += result_proxy.rowcount if result_proxy.rowcount > 0 else 0
                else:  # dialect_name == "sqlite" (validated above)
                    from sqlalchemy.dialects.sqlite import insert as sqlite_insert
                    stmt = sqlite_insert(Job.__table__).values(**col_values)
                    stmt = stmt.on_conflict_do_nothing(index_elements=["job_id"])
                    result_proxy = session.execute(stmt)
                    actual_inserted += result_proxy.rowcount if result_proxy.rowcount > 0 else 0

            # --- Repairs (guarded WHERE state = UNKNOWN_END, bulk UPDATE) ---
            for raw_item in to_repair:
                job_dict = self._normalize_reconciliation_item(raw_item)
                job_id = job_dict.get("job_id")
                if not job_id:
                    continue

                # Build update values (exclude job_id; normalise state).
                # Fail closed: if the target state is missing or invalid, skip
                # the row entirely — do NOT apply a partial UPDATE that sets
                # final_state_recorded=True while state remains UNKNOWN_END.
                # Use Job.__table__.c membership (actual DB columns) rather than
                # hasattr() — see insert block comment above.
                _job_columns = {c.key for c in Job.__table__.c}
                update_vals: Dict[str, Any] = {}
                state_valid = False
                for key, value in job_dict.items():
                    if key == "job_id":
                        continue
                    if key == "state":
                        try:
                            update_vals["state"] = JobState(value)
                            state_valid = True
                        except (ValueError, KeyError):
                            logger.warning(
                                "apply_reconciliation_batch: skipping repair of job %s — "
                                "invalid state value %r cannot be mapped to JobState. "
                                "Row will not be updated to avoid leaving UNKNOWN_END in a "
                                "half-repaired state.",
                                job_id, value,
                            )
                    elif key in _job_columns:
                        update_vals[key] = value

                # Fail closed: refuse to repair without a valid target state.
                # A repair without a clear target state is ambiguous and unsafe;
                # skip the record rather than partially updating other columns.
                if not state_valid:
                    continue

                update_vals["final_state_recorded"] = True
                update_vals.pop("system", None)  # never re-attribute a job

                # Conditional bulk UPDATE — only touches rows still in UNKNOWN_END
                from sqlalchemy import update as sa_update
                stmt = (
                    sa_update(Job.__table__)
                    .where(Job.__table__.c.job_id == job_id)
                    .where(Job.__table__.c.state == JobState.UNKNOWN_END)
                    .values(**update_vals)
                )
                if scope_system:
                    # Core statements bypass ORM loader criteria: scope explicitly.
                    stmt = stmt.where(Job.__table__.c.system == scope_system)
                result_proxy = session.execute(stmt)
                actual_repaired += result_proxy.rowcount if result_proxy.rowcount > 0 else 0

            # No explicit commit here: DatabaseManager.get_session()
            # auto-commits on clean context-manager exit.  An explicit
            # commit would be a silent no-op but is misleading — the contract is
            # that get_session() owns the transaction boundary.

        return {"inserted": actual_inserted, "repaired": actual_repaired}

    def get_latest_successful_reconciliation_time(self) -> Optional[datetime]:
        """Return the end_time of the most recent successful reconciliation run.

        Returns None if no successful run exists in history_reconciliation_log.
        Used to seed _last_reconciliation_completed from durable storage on
        daemon startup, avoiding a redundant immediate run after restart.
        """
        from .models import HistoryReconciliationLog

        with self.get_session() as session:
            row = (
                session.query(HistoryReconciliationLog.end_time)
                .filter(HistoryReconciliationLog.status == "success")
                .order_by(HistoryReconciliationLog.end_time.desc())
                .first()
            )
            return row[0] if row else None

    def write_reconciliation_log(self, result: "ReconciliationResult") -> None:
        """Persist a ReconciliationResult as a history_reconciliation_log row.

        This is best-effort: callers must catch any exception themselves and
        log it without rolling back already-committed job batches.
        """
        from .models import HistoryReconciliationLog

        # Truncate error message to column bound (500 chars)
        err_msg = result.error_message
        if err_msg and len(err_msg) > 500:
            err_msg = err_msg[:497] + "..."

        log_row = HistoryReconciliationLog(
            start_time=getattr(result, "start_time", None),
            end_time=getattr(result, "end_time", None),
            status=result.status,
            observed=result.observed,
            terminal_candidates=result.terminal_candidates,
            inserted=result.inserted,
            repaired=result.repaired,
            unchanged=result.unchanged,
            parse_errors=result.parse_errors,
            oldest_terminal_time=result.oldest_terminal_time,
            newest_terminal_time=result.newest_terminal_time,
            duration_seconds=result.duration_seconds,
            error_message=err_msg,
        )
        with self.get_session() as session:
            session.add(log_row)
            session.commit()


class JobStateInfo:
    """Information about a job's current state"""
    
    def __init__(self, state: JobState, priority: int, execution_node: Optional[str], queue: str):
        self.state = state
        self.priority = priority
        self.execution_node = execution_node
        self.queue = queue
    
    @classmethod
    def from_job(cls, job: Job) -> 'JobStateInfo':
        """Create from job object"""
        return cls(
            state=job.state,
            priority=job.priority,
            execution_node=job.execution_node,
            queue=job.queue
        )
    
    @classmethod
    def from_pbs_job(cls, job: 'PBSJob') -> 'JobStateInfo':
        """Create from PBSJob object"""
        return cls(
            state=job.state,
            priority=job.priority,
            execution_node=job.execution_node,
            queue=job.queue
        )
    
    def has_changes(self, job: Job) -> bool:
        """Check if job has state changes"""
        return (
            self.state != job.state or
            self.priority != job.priority or
            self.execution_node != job.execution_node or
            self.queue != job.queue
        )


class QueueRepository(BaseRepository):
    """Repository for queue-related database operations"""
    def create_or_update_queue(self, queue_data: Dict[str, Any]) -> Queue:
        with self.get_session() as session:
            q = session.query(Queue).filter(Queue.name == queue_data.get('name')).first()
            if not q:
                q = Queue(name=queue_data.get('name'))
                session.add(q)
            for key, value in queue_data.items():
                if hasattr(q, key):
                    setattr(q, key, value)
            session.commit()
            session.refresh(q)
            session.expunge(q)
            return q
    
    def get_queue_by_name(self, name: str) -> Optional[Queue]:
        """Get queue by name"""
        with self.get_session() as session:
            queue = session.query(Queue).filter(Queue.name == name).first()
            if queue:
                # Force loading of all attributes to avoid detached instance issues
                session.expunge(queue)
            return queue
    
    def get_all_queues(self) -> List[Queue]:
        """Get all queues"""
        with self.get_session() as session:
            queues = session.query(Queue).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return queues
    
    def get_enabled_queues(self) -> List[Queue]:
        """Get enabled queues"""
        with self.get_session() as session:
            queues = session.query(Queue).filter(
                Queue.state.in_([QueueState.ENABLED_STARTED, QueueState.ENABLED_STOPPED])
            ).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return queues
    
    def add_queue(self, queue: Queue) -> Queue:
        """Add new queue to database"""
        with self.get_session() as session:
            session.add(queue)
            session.commit()
            return queue
    
    def upsert_queues(self, queues: List[Queue]) -> None:
        """Insert or update queues in database"""
        with self.get_session() as session:
            for queue in queues:
                existing = session.query(Queue).filter(Queue.name == queue.name).first()
                if existing:
                    # Update existing queue
                    for attr, value in queue.__dict__.items():
                        if not attr.startswith('_'):
                            setattr(existing, attr, value)
                else:
                    # Add new queue
                    session.add(queue)
            session.commit()
    
    def update_queue(self, queue: Queue) -> Queue:
        """Update existing queue"""
        with self.get_session() as session:
            session.merge(queue)
            session.commit()
            return queue
    
    def delete_queue(self, name: str) -> bool:
        """Delete queue by name"""
        with self.get_session() as session:
            queue = session.query(Queue).filter(Queue.name == name).first()
            if queue:
                session.delete(queue)
                session.commit()
                return True
            return False
    
    def get_queue_snapshots(self, queue_name: str, hours: int = 24) -> List[QueueSnapshot]:
        """Get recent queue snapshots"""
        cutoff_time = datetime.now(timezone.utc) - timedelta(hours=hours)
        with self.get_session() as session:
            return session.query(QueueSnapshot).filter(
                and_(QueueSnapshot.queue_name == queue_name, 
                     QueueSnapshot.timestamp >= cutoff_time)
            ).order_by(QueueSnapshot.timestamp).all()
    
    def add_queue_snapshot(self, queue_name: "Union[str, QueueSnapshot]", snapshot_data: Optional[Dict[str, Any]] = None) -> QueueSnapshot:
        """Add queue snapshot. Accepts either a QueueSnapshot or (queue_name, data)."""
        with self.get_session() as session:
            if isinstance(queue_name, QueueSnapshot):
                snap = queue_name
            else:
                data = snapshot_data or {}
                filtered = {k: v for k, v in data.items() if hasattr(QueueSnapshot, k)}
                snap = QueueSnapshot(queue_name=queue_name, **filtered)
            session.add(snap)
            session.commit()
            session.refresh(snap)
            session.expunge(snap)
            return snap
    
    def add_queue_snapshots(self, snapshots: List[QueueSnapshot]) -> None:
        """Add multiple queue snapshots"""
        with self.get_session() as session:
            session.add_all(snapshots)
            session.commit()
    
    def get_queue_utilization_history(self, queue_name: str, days: int = 7) -> List[Dict[str, Any]]:
        """Get queue utilization history"""
        cutoff_time = datetime.now(timezone.utc) - timedelta(days=days)
        with self.get_session() as session:
            snapshots = session.query(QueueSnapshot).filter(
                and_(QueueSnapshot.queue_name == queue_name,
                     QueueSnapshot.timestamp >= cutoff_time)
            ).order_by(QueueSnapshot.timestamp).all()
            
            return [
                {
                    'timestamp': snapshot.timestamp,
                    'utilization_percent': snapshot.utilization_percent,
                    'running_jobs': snapshot.running_jobs,
                    'queued_jobs': snapshot.queued_jobs
                }
                for snapshot in snapshots
            ]


class NodeRepository(BaseRepository):
    """Repository for node-related database operations"""
    def _get_next_snapshot_index(self, session: Session) -> int:
        """Get the next available snapshot index for a node."""
        max_index = session.query(func.max(Node.snapshot_index)).scalar()
        return 0 if max_index is None else max_index + 1

    def create_or_update_node(self, node_data: Dict[str, Any]) -> Node:
        with self.get_session() as session:
            n = session.query(Node).filter(Node.name == node_data.get('name')).first()
            if not n:
                n = Node(name=node_data.get('name'))
                n.snapshot_index = self._get_next_snapshot_index(session)
                session.add(n)
            for key, value in node_data.items():
                if hasattr(n, key):
                    if key == 'snapshot_index' and value is None:
                        continue
                    setattr(n, key, value)
            session.commit()
            session.refresh(n)
            session.expunge(n)
            return n
    
    def get_node_by_name(self, name: str) -> Optional[Node]:
        """Get node by name"""
        with self.get_session() as session:
            node = session.query(Node).filter(Node.name == name).first()
            if node:
                # Force loading of all attributes to avoid detached instance issues
                session.expunge(node)
            return node
    
    def get_all_nodes(self) -> List[Node]:
        """Get all nodes"""
        with self.get_session() as session:
            nodes = session.query(Node).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return nodes
    
    def get_available_nodes(self) -> List[Node]:
        """Get available nodes"""
        with self.get_session() as session:
            nodes = session.query(Node).filter(
                Node.state.in_([NodeState.FREE, NodeState.JOB_SHARING])
            ).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return nodes
    
    def get_nodes_by_state(self, state: NodeState) -> List[Node]:
        """Get nodes in specific state"""
        with self.get_session() as session:
            nodes = session.query(Node).filter(Node.state == state).all()
            # Force loading of all attributes to avoid detached instance issues
            session.expunge_all()
            return nodes
    
    def add_node(self, node: Node) -> Node:
        """Add new node to database"""
        with self.get_session() as session:
            session.add(node)
            session.commit()
            return node
    
    def upsert_nodes(self, nodes: List[Node]) -> None:
        """Insert or update nodes in database"""
        with self.get_session() as session:
            for node in sorted(nodes, key=lambda n: n.name):
                existing = session.query(Node).filter(Node.name == node.name).first()
                if existing:
                    # Update existing node
                    for attr, value in node.__dict__.items():
                        if attr.startswith('_'):
                            continue
                        if attr == 'snapshot_index':
                            continue
                        setattr(existing, attr, value)
                else:
                    # Add new node
                    if node.snapshot_index is None:
                        node.snapshot_index = self._get_next_snapshot_index(session)
                    session.add(node)
            session.commit()
    
    def update_node(self, node: Node) -> Node:
        """Update existing node"""
        with self.get_session() as session:
            session.merge(node)
            session.commit()
            return node
    
    def delete_node(self, name: str) -> bool:
        """Delete node by name"""
        with self.get_session() as session:
            node = session.query(Node).filter(Node.name == name).first()
            if node:
                session.delete(node)
                session.commit()
                return True
            return False
    
    def get_node_snapshots(self, hours: int = 24) -> List[NodeSnapshot]:
        """Get recent node snapshots"""
        cutoff_time = datetime.now(timezone.utc) - timedelta(hours=hours)
        with self.get_session() as session:
            return session.query(NodeSnapshot).filter(
                NodeSnapshot.timestamp >= cutoff_time
            ).order_by(NodeSnapshot.timestamp).all()
    
    def add_node_snapshot(self, snapshot: NodeSnapshot) -> NodeSnapshot:
        """Add node snapshot entry."""
        with self.get_session() as session:
            session.add(snapshot)
            session.commit()
            session.refresh(snapshot)
            session.expunge(snapshot)
            return snapshot
    
    def get_node_index_map(self) -> Dict[str, int]:
        """Return mapping of node name to snapshot index."""
        with self.get_session() as session:
            nodes = session.query(Node.name, Node.snapshot_index).order_by(Node.snapshot_index).all()
            return {name: index for name, index in nodes if index is not None}


class SystemRepository(BaseRepository):
    """Repository for system snapshot operations"""
    
    def get_latest_system_snapshot(self) -> Optional[SystemSnapshot]:
        """Get the most recent system snapshot"""
        with self.get_session() as session:
            snapshot = session.query(SystemSnapshot).order_by(desc(SystemSnapshot.timestamp)).first()
            if snapshot:
                session.expunge(snapshot)
            return snapshot
    
    def get_system_snapshots(self, hours: int = 24) -> List[SystemSnapshot]:
        """Get system snapshots from the last N hours"""
        cutoff_time = datetime.now(timezone.utc) - timedelta(hours=hours)
        with self.get_session() as session:
            snapshots = session.query(SystemSnapshot).filter(
                SystemSnapshot.timestamp >= cutoff_time
            ).order_by(desc(SystemSnapshot.timestamp)).all()
            session.expunge_all()
            return snapshots
    
    def add_system_snapshot(self, snapshot: SystemSnapshot) -> SystemSnapshot:
        """Add system snapshot to database"""
        with self.get_session() as session:
            session.add(snapshot)
            session.commit()
            return snapshot
    
    def get_system_utilization_history(self, days: int = 7) -> List[Dict[str, Any]]:
        """Get system utilization history for analysis"""
        cutoff_date = datetime.now(timezone.utc) - timedelta(days=days)
        with self.get_session() as session:
            snapshots = session.query(SystemSnapshot).filter(
                SystemSnapshot.timestamp >= cutoff_date
            ).order_by(SystemSnapshot.timestamp).all()
            
            history = []
            for snapshot in snapshots:
                history.append({
                    'timestamp': snapshot.timestamp,
                    'total_jobs': snapshot.total_jobs,
                    'running_jobs': snapshot.running_jobs,
                    'queued_jobs': snapshot.queued_jobs,
                    'total_nodes': snapshot.total_nodes,
                    'available_nodes': snapshot.available_nodes,
                    'system_utilization_percent': snapshot.system_utilization_percent,
                    'avg_queue_time_minutes': snapshot.avg_queue_time_minutes,
                    'avg_runtime_minutes': snapshot.avg_runtime_minutes
                })
            
            session.expunge_all()
            return history


class ReservationRepository(BaseRepository):
    """Repository for reservation-related database operations"""
    
    def get_reservation_by_id(self, reservation_id: str) -> Optional[Reservation]:
        """Get reservation by ID"""
        with self.get_session() as session:
            reservation = session.query(Reservation).filter(Reservation.reservation_id == reservation_id).first()
            if reservation:
                session.expunge(reservation)
            return reservation
    
    def get_active_reservations(self) -> List[Reservation]:
        """Get all active reservations (confirmed or running)"""
        with self.get_session() as session:
            reservations = session.query(Reservation).filter(
                Reservation.state.in_([ReservationState.CONFIRMED, ReservationState.RUNNING, 
                                     ReservationState.CONFIRMED_SHORT, ReservationState.RUNNING_SHORT])
            ).all()
            session.expunge_all()
            return reservations
    
    def get_reservations_by_user(self, user: str) -> List[Reservation]:
        """Get reservations for specific user"""
        with self.get_session() as session:
            reservations = session.query(Reservation).filter(Reservation.owner == user).all()
            session.expunge_all()
            return reservations
    
    def get_reservations_by_queue(self, queue: str) -> List[Reservation]:
        """Get reservations in specific queue"""
        with self.get_session() as session:
            reservations = session.query(Reservation).filter(Reservation.queue == queue).all()
            session.expunge_all()
            return reservations
    
    def get_reservations_by_state(self, state: ReservationState) -> List[Reservation]:
        """Get reservations in specific state"""
        with self.get_session() as session:
            reservations = session.query(Reservation).filter(Reservation.state == state).all()
            session.expunge_all()
            return reservations
    
    def get_historical_reservations(self, user: Optional[str] = None, days: int = 30) -> List[Reservation]:
        """Get historical reservations from database"""
        cutoff_date = datetime.now(timezone.utc) - timedelta(days=days)
        with self.get_session() as session:
            query = session.query(Reservation).filter(Reservation.last_updated >= cutoff_date)
            if user:
                query = query.filter(Reservation.owner == user)
            reservations = query.all()
            session.expunge_all()
            return reservations
    
    def add_reservation(self, reservation: Reservation) -> Reservation:
        """Add new reservation to database"""
        with self.get_session() as session:
            session.add(reservation)
            session.commit()
            return reservation
    
    def upsert_reservations(self, reservations: List[Reservation]) -> None:
        """Insert or update reservations in database"""
        with self.get_session() as session:
            for reservation in reservations:
                # Check if reservation exists
                existing = session.query(Reservation).filter(
                    Reservation.reservation_id == reservation.reservation_id
                ).first()
                
                if existing:
                    # Update existing reservation
                    for key, value in reservation.__dict__.items():
                        if not key.startswith('_'):
                            setattr(existing, key, value)
                    existing.last_updated = datetime.now(timezone.utc)
                else:
                    # Add new reservation
                    session.add(reservation)
            
            session.commit()
    
    def update_reservation(self, reservation: Reservation) -> Reservation:
        """Update existing reservation"""
        with self.get_session() as session:
            session.merge(reservation)
            session.commit()
            return reservation
    
    def delete_reservation(self, reservation_id: str) -> bool:
        """Delete reservation by ID"""
        with self.get_session() as session:
            reservation = session.query(Reservation).filter(Reservation.reservation_id == reservation_id).first()
            if reservation:
                session.delete(reservation)
                session.commit()
                return True
            return False
    
    def get_reservation_history(self, reservation_id: str) -> List[ReservationHistory]:
        """Get history for a specific reservation"""
        with self.get_session() as session:
            history = session.query(ReservationHistory).filter(
                ReservationHistory.reservation_id == reservation_id
            ).order_by(ReservationHistory.timestamp).all()
            session.expunge_all()
            return history
    
    def add_reservation_history(self, history: ReservationHistory) -> ReservationHistory:
        """Add reservation history entry"""
        with self.get_session() as session:
            session.add(history)
            session.commit()
            return history
    
    def add_reservation_history_batch(self, histories: List[ReservationHistory]) -> None:
        """Add multiple reservation history entries"""
        with self.get_session() as session:
            session.add_all(histories)
            session.commit()
    
    def get_latest_reservation_states(self) -> Dict[str, 'ReservationStateInfo']:
        """Get latest state for each reservation"""
        with self.get_session() as session:
            # Get the most recent history entry for each reservation
            latest_states = {}
            
            # Get all reservations with their current state
            reservations = session.query(Reservation).all()
            for reservation in reservations:
                latest_states[reservation.reservation_id] = ReservationStateInfo(
                    state=reservation.state,
                    owner=reservation.owner,
                    queue=reservation.queue,
                    last_updated=reservation.last_updated
                )
            
            session.expunge_all()
            return latest_states
    
    def get_user_reservation_statistics(self, user: str, days: int = 30) -> Dict[str, Any]:
        """Get reservation statistics for a user"""
        cutoff_date = datetime.now(timezone.utc) - timedelta(days=days)
        with self.get_session() as session:
            # Get user's reservations
            reservations = session.query(Reservation).filter(
                Reservation.owner == user,
                Reservation.last_updated >= cutoff_date
            ).all()
            
            # Calculate statistics
            total_reservations = len(reservations)
            active_reservations = len([r for r in reservations if r.state in [
                ReservationState.CONFIRMED, ReservationState.RUNNING,
                ReservationState.CONFIRMED_SHORT, ReservationState.RUNNING_SHORT
            ]])
            
            total_node_hours = sum(
                (r.nodes or 0) * (r.duration_seconds or 0) / 3600 
                for r in reservations if r.nodes and r.duration_seconds
            )
            
            # Group by state
            state_counts = {}
            for reservation in reservations:
                state = reservation.state.value
                state_counts[state] = state_counts.get(state, 0) + 1
            
            session.expunge_all()
            
            return {
                'total_reservations': total_reservations,
                'active_reservations': active_reservations,
                'total_node_hours': total_node_hours,
                'state_distribution': state_counts,
                'period_days': days
            }
    
    def get_recent_reservations(self, limit: int = 100) -> List[Reservation]:
        """Get recent reservations"""
        with self.get_session() as session:
            reservations = session.query(Reservation).order_by(
                desc(Reservation.last_updated)
            ).limit(limit).all()
            session.expunge_all()
            return reservations
    
    def get_potentially_missing_reservations(self, threshold_minutes: int = 30) -> List[Reservation]:
        """
        Get reservations that might be missing from PBS output
        
        Returns reservations that:
        1. Are in active states (CONFIRMED, RUNNING, etc.)
        2. Haven't been updated recently (threshold_minutes)
        3. Don't have final_state_recorded=True
        
        Args:
            threshold_minutes: Minutes since last update to consider potentially missing
            
        Returns:
            List of potentially missing reservations
        """
        threshold_time = datetime.now(timezone.utc) - timedelta(minutes=threshold_minutes)
        
        with self.get_session() as session:
            reservations = session.query(Reservation).filter(
                # Active states only
                Reservation.state.in_([
                    ReservationState.CONFIRMED, ReservationState.RUNNING,
                    ReservationState.CONFIRMED_SHORT, ReservationState.RUNNING_SHORT,
                    ReservationState.DEGRADED
                ]),
                # Not updated recently
                Reservation.last_updated < threshold_time,
                # Final state not yet recorded
                Reservation.final_state_recorded == False
            ).all()
            
            session.expunge_all()
            return reservations
    
    def mark_reservation_final_state(self, reservation_id: str, final_state: ReservationState) -> bool:
        """
        Mark a reservation as having reached its final state
        
        Args:
            reservation_id: The reservation ID
            final_state: The final state to set
            
        Returns:
            True if reservation was found and updated
        """
        with self.get_session() as session:
            reservation = session.query(Reservation).filter(
                Reservation.reservation_id == reservation_id
            ).first()
            
            if reservation:
                reservation.state = final_state
                reservation.final_state_recorded = True
                reservation.last_updated = datetime.now(timezone.utc)
                session.commit()
                return True
            
            return False


class ReservationStateInfo:
    """Information about a reservation's current state"""
    
    def __init__(self, state: ReservationState, owner: str, queue: str, last_updated: datetime):
        self.state = state
        self.owner = owner
        self.queue = queue
        self.last_updated = last_updated
    
    @classmethod
    def from_reservation(cls, reservation: Reservation) -> 'ReservationStateInfo':
        """Create from reservation object"""
        return cls(
            state=reservation.state,
            owner=reservation.owner,
            queue=reservation.queue,
            last_updated=reservation.last_updated
        )
    
    def has_changes(self, reservation: Reservation) -> bool:
        """Check if reservation has state changes"""
        return (
            self.state != reservation.state or
            self.owner != reservation.owner or
            self.queue != reservation.queue
        )


class DataCollectionRepository(BaseRepository):
    """Repository for data collection logging"""
    
    def log_collection_start(self, collection_type: str) -> int:
        """Log start of data collection"""
        with self.get_session() as session:
            log_entry = DataCollectionLog(
                collection_type=collection_type,
                status=DataCollectionStatus.SUCCESS,  # Will be updated on completion
                timestamp=datetime.now(timezone.utc)
            )
            session.add(log_entry)
            session.commit()
            session.refresh(log_entry)
            return log_entry.id
    
    def log_collection_complete(self, log_id: int, status: DataCollectionStatus,
                              jobs_collected: int = 0, queues_collected: int = 0,
                              nodes_collected: int = 0, reservations_collected: int = 0,
                              duration: float = 0, error_message: str = None) -> None:
        """Log completion of data collection"""
        with self.get_session() as session:
            collection_log = session.query(DataCollectionLog).filter(DataCollectionLog.id == log_id).first()
            if collection_log:
                collection_log.status = status
                collection_log.jobs_collected = jobs_collected
                collection_log.queues_collected = queues_collected
                collection_log.nodes_collected = nodes_collected
                collection_log.reservations_collected = reservations_collected
                collection_log.duration_seconds = duration
                collection_log.error_message = error_message
                session.commit()
    
    def get_recent_collections(self, hours: int = 24) -> List[Dict[str, Any]]:
        """Get recent data collection logs"""
        cutoff_time = datetime.now(timezone.utc) - timedelta(hours=hours)
        with self.get_session() as session:
            logs = session.query(DataCollectionLog).filter(
                DataCollectionLog.timestamp >= cutoff_time
            ).order_by(desc(DataCollectionLog.timestamp)).all()
            
            # Convert to plain dictionaries to avoid session detachment issues
            result = []
            for log in logs:
                result.append({
                    'timestamp': log.timestamp,
                    'collection_type': log.collection_type,
                    'status': log.status.value if log.status else 'UNKNOWN',
                    'jobs_collected': log.jobs_collected or 0,
                    'queues_collected': log.queues_collected or 0,
                    'nodes_collected': log.nodes_collected or 0,
                    'duration_seconds': log.duration_seconds or 0,
                    'error_message': log.error_message
                })
            return result
    
    def get_collection_statistics(self) -> Dict[str, Any]:
        """Get collection statistics"""
        with self.get_session() as session:
            # Count collections by status
            stats = {}
            for status in DataCollectionStatus:
                count = session.query(DataCollectionLog).filter(
                    DataCollectionLog.status == status
                ).count()
                stats[f"{status.value}_count"] = count
            
            # Recent success rate
            recent_logs = session.query(DataCollectionLog).filter(
                DataCollectionLog.timestamp >= datetime.now(timezone.utc) - timedelta(hours=24)
            ).all()
            
            if recent_logs:
                success_count = sum(1 for log in recent_logs if log.status == DataCollectionStatus.SUCCESS)
                stats['recent_success_rate'] = success_count / len(recent_logs) * 100
            else:
                stats['recent_success_rate'] = 0
            
            # Average collection time
            avg_duration = session.query(func.avg(DataCollectionLog.duration_seconds)).filter(
                DataCollectionLog.duration_seconds.isnot(None)
            ).scalar()
            stats['avg_collection_time_seconds'] = avg_duration or 0
            
            return stats

# Repository factory for easy access
class RepositoryFactory:
    """Factory for creating repository instances"""
    
    def __init__(self, config: Optional[Config] = None):
        self.config = config or Config()
    
    def get_job_repository(self) -> JobRepository:
        return JobRepository(self.config)
    
    def get_queue_repository(self) -> QueueRepository:
        return QueueRepository(self.config)
    
    def get_node_repository(self) -> NodeRepository:
        return NodeRepository(self.config)
    
    def get_system_repository(self) -> SystemRepository:
        return SystemRepository(self.config)
    
    def get_reservation_repository(self) -> ReservationRepository:
        return ReservationRepository(self.config)
    
    def get_data_collection_repository(self) -> DataCollectionRepository:
        return DataCollectionRepository(self.config) 
