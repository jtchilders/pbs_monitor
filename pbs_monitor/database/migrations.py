"""
Database Migration Utilities for PBS Monitor

This module provides utilities for database initialization, schema updates,
and data migrations for the PBS Monitor database.

NOTE: Migration operations (ALTER TABLE, etc.) are dialect-neutral and should
work on both SQLite and PostgreSQL. Tested against both backends.
"""

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, Dict, Any, List
from sqlalchemy import inspect, text, bindparam
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError

from .models import Base, Job, JobHistory, Queue, QueueSnapshot, Node, NodeSnapshot, SystemSnapshot, Reservation, ReservationHistory, ReservationUtilization, DataCollectionLog, HistoryReconciliationLog
from .connection import get_database_manager, DatabaseManager
from ..config import Config
from ..utils.logging_setup import create_pbs_logger

logger = create_pbs_logger(__name__)

class DatabaseMigration:
    """Database migration manager"""
    
    def __init__(self, config: Optional[Config] = None):
        self.config = config or Config()
        self.db_manager = get_database_manager(config)
        self.db_manager.initialize()
        
    def check_database_exists(self) -> bool:
        """Check if database exists and is accessible"""
        try:
            with self.db_manager.get_session() as session:
                session.execute(text("SELECT 1"))
                return True
        except Exception as e:
            logger.error(f"Database check failed: {str(e)}")
            return False
    
    def get_existing_tables(self) -> List[str]:
        """Get list of existing tables in database"""
        try:
            inspector = inspect(self.db_manager.engine)
            return inspector.get_table_names()
        except Exception as e:
            logger.error(f"Failed to get table names: {str(e)}")
            return []
    
    def get_required_tables(self) -> List[str]:
        """Get list of required tables from models"""
        return [
            'jobs',
            'job_history',
            'queues',
            'queue_snapshots',
            'nodes',
            'node_snapshots',
            'system_snapshots',
            'reservations',
            'reservation_history',
            'reservation_utilization',
            'data_collection_log',
            'history_reconciliation_log',
        ]
    
    def check_schema_version(self) -> Optional[str]:
        """Check current schema version.
        Inspects actual column presence to determine schema version:
          - None: no tables yet
          - 1.0.0: jobs table present but no reservation tables
          - 1.1.0: reservation tables present but no outcome_class column
          - 1.2.0: outcome_class column present on jobs table (latest)
        """
        try:
            existing = self.get_existing_tables()
            if not existing:
                return None
            inspector = inspect(self.db_manager.engine)
            # Check jobs-table columns (v1.2 = outcome_class, v1.3 = occupied_seconds)
            if 'jobs' in existing:
                job_cols = [c['name'] for c in inspector.get_columns('jobs')]
                if 'system' in job_cols:
                    if 'queues' in existing and 'system' in [
                            c['name'] for c in inspector.get_columns('queues')]:
                        return "1.6.0"
                    return "1.5.0"
                if 'run_count' in job_cols:
                    return "1.4.0"
                if 'occupied_seconds' in job_cols:
                    return "1.3.0"
                if 'outcome_class' in job_cols:
                    return "1.2.0"
            # Check for reservation tables (v1.1)
            if 'reservations' in existing:
                return "1.1.0"
            return "1.0.0"
        except Exception:
            return None
    
    def create_fresh_database(self) -> None:
        """Create a fresh database with all tables."""
        logger.info("Creating fresh database...")
        try:
            Base.metadata.create_all(self.db_manager.engine)
            logger.info("All tables created successfully")
        except Exception as e:
            logger.error(f"Failed to create database: {str(e)}")
            raise
        # Ensure auxiliary table (idempotent – also handled by Base.metadata above,
        # but explicit call guards against any future Base-exclusion).
        self.ensure_history_reconciliation_log_table()
    
    def _create_initial_data(self) -> None:
        """No-op for initial data to avoid write issues in test environments."""
        logger.info("Skipping initial data creation for fresh database")
        return None
    
    def migrate_to_latest(self) -> None:
        """Migrate database to latest schema version"""
        current_version = self.check_schema_version()
        
        if current_version is None:
            logger.info("No existing schema detected, creating fresh database")
            self.create_fresh_database()
            return
        
        logger.info(f"Current schema version: {current_version}")
        
        # Migration path from 1.0.0 to 1.1.0 (add reservation tables)
        if current_version == "1.0.0":
            logger.info("Migrating from v1.0.0 to v1.1.0 (adding reservation tables)")
            self.migrate_to_v1_1_reservations()
            current_version = "1.1.0"
        
        # Migration path from 1.1.0 to 1.2.0 (add outcome_class column + indexes)
        if current_version == "1.1.0":
            logger.info("Migrating from v1.1.0 to v1.2.0 (adding outcome_class column)")
            self.migrate_to_v1_2_outcome_class()
            current_version = "1.2.0"

        # Migration path from 1.2.0 to 1.3.0 (add occupied_seconds column)
        if current_version == "1.2.0":
            logger.info("Migrating from v1.2.0 to v1.3.0 (adding occupied_seconds column)")
            self.migrate_to_v1_3_occupied_seconds()
            current_version = "1.3.0"

        # Migration path from 1.3.0 to 1.4.0 (add run_count column)
        if current_version == "1.3.0":
            logger.info("Migrating from v1.3.0 to v1.4.0 (adding run_count column)")
            self.migrate_to_v1_4_run_count()
            current_version = "1.4.0"

        # Migration path from 1.4.0 to 1.5.0 (add system column)
        if current_version == "1.4.0":
            logger.info("Migrating from v1.4.0 to v1.5.0 (adding system column)")
            self.migrate_to_v1_5_system()
            current_version = "1.5.0"

        # Always ensure the auxiliary audit table exists, regardless of version.
        # This is NOT a numbered migration; it is idempotent on every call.
        # (Must precede v1.6, which adds a system column to it.)
        self.ensure_history_reconciliation_log_table()

        # Migration path from 1.5.0 to 1.6.0 (system on supporting tables)
        if current_version == "1.5.0":
            logger.info("Migrating from v1.5.0 to v1.6.0 (system on supporting tables)")
            self.migrate_to_v1_6_system_tables()
            current_version = "1.6.0"

        if current_version != "1.6.0":
            logger.warning(f"Unknown schema version: {current_version}")
    
    def migrate_to_v1_1_reservations(self) -> None:
        """Add reservation tables for version 1.1"""
        logger.info("Migrating to v1.1 - Adding reservation tables")
        
        try:
            # Check if tables already exist
            inspector = inspect(self.db_manager.engine)
            existing_tables = inspector.get_table_names()
            
            new_tables = ['reservations', 'reservation_history', 'reservation_utilization']
            tables_to_create = [table for table in new_tables if table not in existing_tables]
            
            if tables_to_create:
                logger.info(f"Creating reservation tables: {', '.join(tables_to_create)}")
                
                # Create only the new tables
                Reservation.__table__.create(self.db_manager.engine, checkfirst=True)
                ReservationHistory.__table__.create(self.db_manager.engine, checkfirst=True)
                ReservationUtilization.__table__.create(self.db_manager.engine, checkfirst=True)
                
                logger.info("Reservation tables created successfully")
            else:
                logger.info("Reservation tables already exist")
            
            # Add reservations_collected column to data_collection_log if it doesn't exist
            self._add_reservations_collected_column()
            
            logger.info("Migration to v1.1.0 completed successfully")
            
        except Exception as e:
            logger.error(f"Failed to migrate to v1.1.0: {str(e)}")
            raise
    
    def _add_reservations_collected_column(self) -> None:
        """Add reservations_collected column to data_collection_log table"""
        try:
            inspector = inspect(self.db_manager.engine)
            columns = [col['name'] for col in inspector.get_columns('data_collection_log')]
            
            if 'reservations_collected' not in columns:
                logger.info("Adding reservations_collected column to data_collection_log")
                with self.db_manager.get_session() as session:
                    session.execute(text(
                        "ALTER TABLE data_collection_log ADD COLUMN reservations_collected INTEGER DEFAULT 0"
                    ))
                    session.commit()
                logger.info("reservations_collected column added successfully")
            else:
                logger.info("reservations_collected column already exists")
                
        except Exception as e:
            logger.error(f"Failed to add reservations_collected column: {str(e)}")
            raise

    # ------------------------------------------------------------------
    # v1.2.0 – T0: outcome_class column + indexes
    # ------------------------------------------------------------------

    def migrate_to_v1_2_outcome_class(self) -> None:
        """Add outcome_class VARCHAR column and indexes to the jobs table (v1.2).

        **IMPORTANT – DB BACKUP:** This migration alters a potentially large
        table (~450 k rows on Aurora).  Take a database backup before running
        in production::

            pbs-monitor database backup

        The migration is idempotent — it is safe to run more than once.
        """
        logger.info("Migrating to v1.2 – adding outcome_class column to jobs table")
        logger.warning(
            "T0 migration: back up the database before running this on production data. "
            "Run: pbs-monitor database backup"
        )

        try:
            inspector = inspect(self.db_manager.engine)
            job_cols = [c['name'] for c in inspector.get_columns('jobs')]

            # --- 1. Add the column (idempotent) ---
            if 'outcome_class' not in job_cols:
                logger.info("Adding outcome_class column to jobs table")
                with self.db_manager.get_session() as session:
                    session.execute(text(
                        "ALTER TABLE jobs ADD COLUMN outcome_class VARCHAR(20)"
                    ))
                    session.commit()
                logger.info("outcome_class column added successfully")
            else:
                logger.info("outcome_class column already exists")

            # --- 2. Add indexes (CREATE INDEX IF NOT EXISTS is idempotent) ---
            with self.db_manager.get_session() as session:
                session.execute(text(
                    "CREATE INDEX IF NOT EXISTS ix_jobs_outcome_class "
                    "ON jobs (outcome_class)"
                ))
                session.execute(text(
                    "CREATE INDEX IF NOT EXISTS ix_jobs_end_time_outcome_class "
                    "ON jobs (end_time, outcome_class)"
                ))
                session.commit()
            logger.info("Indexes on outcome_class created/verified")

            logger.info("Migration to v1.2.0 completed successfully")

        except Exception as e:
            logger.error(f"Failed to migrate to v1.2.0: {str(e)}")
            raise

    # ------------------------------------------------------------------
    # v1.3.0 – occupied_seconds column (true node-occupancy time)
    # ------------------------------------------------------------------

    def migrate_to_v1_3_occupied_seconds(self) -> None:
        """Add ``occupied_seconds`` INTEGER column to the jobs table (v1.3).

        ``occupied_seconds`` holds PBS's measured node-occupancy time
        (``resources_used.walltime``), which — unlike ``actual_runtime_seconds``
        (elapsed start..end span) — excludes HELD/QUEUED gaps for requeued or
        preempted jobs. It is the correct basis for utilization and
        walltime-efficiency analytics.

        The migration only adds the (nullable) column. Existing rows are left
        NULL and populated separately by
        :meth:`backfill_occupied_seconds`. New collections populate it
        automatically via ``JobConverter.to_database``.

        **IMPORTANT – DB BACKUP:** alters a potentially large table (~450 k rows
        on Aurora). On SQLite run ``pbs-monitor database backup`` first; on
        Postgres use ``pg_dump`` (the CLI backup is SQLite-only).

        The migration is idempotent — safe to run more than once.
        """
        logger.info("Migrating to v1.3 – adding occupied_seconds column to jobs table")
        logger.warning(
            "v1.3 migration: back up the database before running on production data "
            "(SQLite: pbs-monitor database backup; Postgres: pg_dump)."
        )

        try:
            inspector = inspect(self.db_manager.engine)
            job_cols = [c['name'] for c in inspector.get_columns('jobs')]

            if 'occupied_seconds' not in job_cols:
                logger.info("Adding occupied_seconds column to jobs table")
                with self.db_manager.get_session() as session:
                    session.execute(text(
                        "ALTER TABLE jobs ADD COLUMN occupied_seconds INTEGER"
                    ))
                    session.commit()
                logger.info("occupied_seconds column added successfully")
            else:
                logger.info("occupied_seconds column already exists")

            logger.info("Migration to v1.3.0 completed successfully")

        except Exception as e:
            logger.error(f"Failed to migrate to v1.3.0: {str(e)}")
            raise

    # ------------------------------------------------------------------
    # v1.4.0 – run_count column (PBS run-attempt count)
    # ------------------------------------------------------------------

    def migrate_to_v1_4_run_count(self) -> None:
        """Add ``run_count`` INTEGER column to the jobs table (v1.4).

        ``run_count`` holds PBS's ``run_count`` attribute — the number of times
        the scheduler attempted to run the job. A value > 1 means the job was
        requeued/rerun (preemption, node failure, or repeated launch failure).
        It is used to normalize walltime-efficiency denominators
        (``requested_walltime x run_count``) so a requeued job's efficiency stays
        interpretable, and to drive the ``repeated_rerun_held`` Slack alert.

        The migration only adds the (nullable) column plus an index. Existing
        rows are left NULL and populated separately by
        :meth:`backfill_run_count`. New collections populate it automatically
        via ``JobConverter.to_database``.

        **IMPORTANT – DB BACKUP:** alters a potentially large table (~450 k rows
        on Aurora). On SQLite run ``pbs-monitor database backup`` first; on
        Postgres use ``pg_dump`` (the CLI backup is SQLite-only).

        The migration is idempotent — safe to run more than once.
        """
        logger.info("Migrating to v1.4 – adding run_count column to jobs table")
        logger.warning(
            "v1.4 migration: back up the database before running on production data "
            "(SQLite: pbs-monitor database backup; Postgres: pg_dump)."
        )

        try:
            inspector = inspect(self.db_manager.engine)
            job_cols = [c['name'] for c in inspector.get_columns('jobs')]

            if 'run_count' not in job_cols:
                logger.info("Adding run_count column to jobs table")
                with self.db_manager.get_session() as session:
                    session.execute(text(
                        "ALTER TABLE jobs ADD COLUMN run_count INTEGER"
                    ))
                    session.commit()
                logger.info("run_count column added successfully")
            else:
                logger.info("run_count column already exists")

            # Add an index on run_count for the repeated-rerun alert query
            # (idempotent via IF NOT EXISTS, supported on both SQLite and Postgres).
            try:
                with self.db_manager.get_session() as session:
                    session.execute(text(
                        "CREATE INDEX IF NOT EXISTS ix_jobs_run_count "
                        "ON jobs (run_count)"
                    ))
                    session.commit()
                logger.info("ix_jobs_run_count index ensured")
            except Exception as idx_err:  # index is an optimization, not required
                logger.warning(f"Could not create ix_jobs_run_count index: {idx_err}")

            logger.info("Migration to v1.4.0 completed successfully")

        except Exception as e:
            logger.error(f"Failed to migrate to v1.4.0: {str(e)}")
            raise

    # ------------------------------------------------------------------
    # Auxiliary audit table – idempotently ensured (not a numbered migration)
    # ------------------------------------------------------------------

    def ensure_history_reconciliation_log_table(self) -> None:
        """Ensure history_reconciliation_log table exists (idempotent).

        This is an auxiliary table that is created alongside whatever numbered
        schema version is current. It is NOT a numbered migration step; calling
        this method never changes check_schema_version().

        Safe to call multiple times; uses CREATE TABLE IF NOT EXISTS / DDL
        via SQLAlchemy's checkfirst=True so it is dialect-portable.

        The indexes declared in HistoryReconciliationLog.__table_args__
        (ix_history_reconciliation_log_start_time and
        ix_history_reconciliation_log_status) are emitted automatically by
        ``__table__.create()`` — no separate manual index DDL is needed.
        """
        try:
            HistoryReconciliationLog.__table__.create(
                self.db_manager.engine, checkfirst=True
            )
            logger.debug("history_reconciliation_log table ensured")
        except Exception as e:
            logger.error(f"Failed to ensure history_reconciliation_log table: {e}")
            raise

    # ------------------------------------------------------------------
    # v1.5.0 – system column (logical source machine name)
    # ------------------------------------------------------------------

    def migrate_to_v1_5_system(self) -> None:
        """Add ``system`` VARCHAR(32) column to the jobs table (v1.5).

        ``system`` holds the logical source-machine name (e.g. ``"aurora"`` /
        ``"polaris"``) so a shared multi-cluster database can distinguish which
        machine each job came from. It is stamped at ingest from the
        ``pbs.system`` config value; ``job_id`` remains the primary key (the
        FQDN suffix already makes it globally unique), so ``system`` is a fast
        filter/display dimension rather than part of the key.

        The migration only adds the (nullable) column plus an index. Existing
        rows are left NULL and populated separately by :meth:`backfill_system`
        (which stamps a caller-supplied value, since raw PBS data has no
        ``system`` field). New collections populate it automatically via
        ``JobConverter.to_database`` when ``pbs.system`` is set.

        **IMPORTANT – DB BACKUP:** alters a potentially large table (~450 k rows
        on Aurora). On SQLite run ``pbs-monitor database backup`` first; on
        Postgres use ``pg_dump`` (the CLI backup is SQLite-only).

        The migration is idempotent — safe to run more than once.
        """
        logger.info("Migrating to v1.5 – adding system column to jobs table")
        logger.warning(
            "v1.5 migration: back up the database before running on production data "
            "(SQLite: pbs-monitor database backup; Postgres: pg_dump)."
        )

        try:
            inspector = inspect(self.db_manager.engine)
            job_cols = [c['name'] for c in inspector.get_columns('jobs')]

            if 'system' not in job_cols:
                logger.info("Adding system column to jobs table")
                with self.db_manager.get_session() as session:
                    session.execute(text(
                        "ALTER TABLE jobs ADD COLUMN system VARCHAR(32)"
                    ))
                    session.commit()
                logger.info("system column added successfully")
            else:
                logger.info("system column already exists")

            # Index on system for fast per-machine filtering in the shared DB.
            # Idempotent via IF NOT EXISTS (supported on SQLite and Postgres).
            try:
                with self.db_manager.get_session() as session:
                    session.execute(text(
                        "CREATE INDEX IF NOT EXISTS ix_jobs_system "
                        "ON jobs (system)"
                    ))
                    session.commit()
                logger.info("ix_jobs_system index ensured")
            except Exception as idx_err:  # index is an optimization, not required
                logger.warning(f"Could not create ix_jobs_system index: {idx_err}")

            logger.info("Migration to v1.5.0 completed successfully")

        except Exception as e:
            logger.error(f"Failed to migrate to v1.5.0: {str(e)}")
            raise

    def backfill_system(
        self, system_value: str, batch_size: int = 5000, dry_run: bool = False,
        overwrite: bool = False
    ) -> Dict[str, Any]:
        """Backfill ``system`` for existing jobs rows with ``system_value``.

        Unlike the other backfills, ``system`` is NOT derivable from
        ``raw_pbs_data`` — PBS emits no machine name. The value is supplied by
        the caller (from ``pbs.system`` config), because on a single cluster's
        DB every existing row demonstrably came from that one machine.

        **IMPORTANT – DB BACKUP:** updates up to ~458 k rows. Back up first
        (SQLite: ``pbs-monitor database backup``; Postgres: ``pg_dump``).

        Batched (default 5 000 rows/txn) and **idempotent**: by default only
        rows whose ``system`` is currently NULL are updated, so re-running
        touches nothing already stamped. Pass ``overwrite=True`` to force every
        row to ``system_value`` (useful only to correct a mis-stamped DB).

        Args:
            system_value: Machine name to stamp (e.g. "aurora" / "polaris").
            batch_size:   Rows per transaction.
            dry_run:      When True, count but write nothing.
            overwrite:    When True, restamp ALL rows (not just NULL ones).

        Returns:
            Dict with keys: ``updated``, ``skipped``, ``errors``, ``dry_run``.
        """
        if not system_value or not str(system_value).strip():
            raise ValueError(
                "backfill_system requires a non-empty system_value "
                "(set pbs.system in the config or pass --system)."
            )
        system_value = str(system_value).strip()

        logger.info(
            f"Starting v1.5 backfill: system='{system_value}' "
            f"(batch_size={batch_size}, dry_run={dry_run}, overwrite={overwrite})"
        )
        if dry_run:
            logger.info("DRY RUN – no rows will be written")

        stats: Dict[str, Any] = {"updated": 0, "skipped": 0, "errors": 0, "dry_run": dry_run}

        # Predicate selecting rows still needing a value.
        where_clause = "" if overwrite else "WHERE system IS NULL"

        with self.db_manager.get_session() as session:
            offset = 0
            while True:
                rows = session.execute(
                    text(
                        "SELECT job_id FROM jobs "
                        f"{where_clause} "
                        "ORDER BY job_id "
                        f"LIMIT {batch_size} OFFSET {offset}"
                    )
                ).fetchall()

                if not rows:
                    break

                if not dry_run:
                    job_ids = [r[0] for r in rows]
                    session.execute(
                        text(
                            "UPDATE jobs SET system = :sys "
                            "WHERE job_id IN :ids"
                        ).bindparams(bindparam("ids", expanding=True)),
                        {"sys": system_value, "ids": job_ids},
                    )
                    session.commit()

                stats["updated"] += len(rows)

                # In a NULL-only run, updated rows drop out of the filter, so the
                # window naturally advances without incrementing offset. In an
                # overwrite (or dry) run nothing leaves the window, so page by
                # offset.
                if overwrite or dry_run:
                    offset += len(rows)

                logger.info(
                    f"system backfill progress: updated={stats['updated']}, "
                    f"errors={stats['errors']}"
                )

        logger.info(f"v1.5 system backfill complete: {stats}")
        return stats


    # ------------------------------------------------------------------
    # v1.6.0 – system column on every supporting table
    # ------------------------------------------------------------------

    V1_6_SYSTEM_TABLES = (
        'queues', 'queue_snapshots', 'nodes', 'node_snapshots', 'system_snapshots',
        'reservations', 'reservation_history', 'reservation_utilization',
        'data_collection_log', 'history_reconciliation_log',
    )

    def migrate_to_v1_6_system_tables(self, system_value: Optional[str] = None) -> None:
        """Make the supporting tables multi-cluster safe (v1.6).

        Adds ``system VARCHAR(32) NOT NULL DEFAULT ''`` to every supporting
        table and re-keys the two tables whose natural keys collide across
        clusters:

        * ``queues``  PK ``name``            -> ``(system, name)``
          (queue names such as ``debug`` exist on both Aurora and Polaris);
        * ``nodes``   PK ``name``            -> ``(system, name)`` and
          ``UNIQUE(snapshot_index)``         -> ``UNIQUE(system, snapshot_index)``
          (compact node snapshots index nodes cluster-locally from 0).

        The ``queue_snapshots.queue_name -> queues.name`` foreign key is
        dropped (it cannot reference a composite key without also carrying
        ``system``; the ORM relationship joins on both columns instead).
        Reservation IDs embed the PBS server hostname, so reservation keys and
        their foreign keys are unchanged.

        Existing rows are stamped with ``system_value`` (default: the
        ``pbs.system`` config value).  With neither set they keep ``''``
        (single-cluster databases: harmless, nothing filters on it).

        **IMPORTANT – DB BACKUP FIRST** (``pg_dump`` / ``pbs-monitor database
        backup``).  Idempotent; runs in one transaction on PostgreSQL.
        """
        system_value = system_value or getattr(self.config.pbs, 'system', None) or ''
        engine = self.db_manager.engine
        if not system_value:
            # Fail closed on a shared DB: stamping its existing supporting rows
            # '' would hide them from every correctly scoped process.
            with engine.connect() as conn:
                tagged = [r[0] for r in conn.execute(text(
                    "SELECT DISTINCT system FROM jobs WHERE system IS NOT NULL "
                    "AND system <> '' LIMIT 5"))]
            if tagged:
                raise RuntimeError(
                    f"v1.6 migration needs pbs.system (or PBS_MONITOR_SYSTEM): jobs "
                    f"are tagged {tagged}, so existing supporting rows must be "
                    f"attributed to the cluster that owns them")
        logger.info(f"Migrating to v1.6 – system on supporting tables (stamp={system_value!r})")
        if engine.dialect.name == 'postgresql':
            self._v1_6_postgres(system_value)
        else:
            self._v1_6_sqlite(system_value)
        logger.info("Migration to v1.6.0 completed successfully")

    def _v1_6_postgres(self, system_value: str) -> None:
        engine = self.db_manager.engine
        insp = inspect(engine)
        tables = set(insp.get_table_names())
        with engine.begin() as conn:
            ver = conn.execute(text("SHOW server_version_num")).scalar()
            if int(ver) < 110000:
                # Before PG 11, ADD COLUMN ... DEFAULT rewrites every table
                # under an exclusive lock.
                raise RuntimeError(f"v1.6 migration requires PostgreSQL >= 11 (got {ver})")
            # Fail fast instead of queueing behind live readers/writers while
            # holding locks that would block them in turn.
            conn.execute(text("SET LOCAL lock_timeout = '30s'"))
            for t in self.V1_6_SYSTEM_TABLES:
                if t not in tables:
                    continue
                if 'system' not in [c['name'] for c in insp.get_columns(t)]:
                    # PG 11+: ADD COLUMN with a constant default is metadata-only,
                    # so existing rows are stamped without rewriting large
                    # snapshot tables; the default then reverts to ''.
                    lit = system_value.replace("'", "''")
                    conn.execute(text(
                        f"ALTER TABLE {t} ADD COLUMN system VARCHAR(32) NOT NULL "
                        f"DEFAULT '{lit}'"))
                    conn.execute(text(f"ALTER TABLE {t} ALTER COLUMN system SET DEFAULT ''"))
                elif system_value:
                    conn.execute(text(f"UPDATE {t} SET system = :s WHERE system = ''"),
                                 {"s": system_value})
                if t not in ('queues', 'nodes'):
                    conn.execute(text(
                        f"CREATE INDEX IF NOT EXISTS ix_{t}_system ON {t} (system)"))
            for fk in insp.get_foreign_keys('queue_snapshots'):
                if fk.get('referred_table') == 'queues' and fk.get('name'):
                    conn.execute(text(
                        f'ALTER TABLE queue_snapshots DROP CONSTRAINT "{fk["name"]}"'))
            for t in ('queues', 'nodes'):
                pk = insp.get_pk_constraint(t)
                if pk.get('constrained_columns') != ['system', 'name']:
                    if pk.get('name'):
                        conn.execute(text(f'ALTER TABLE {t} DROP CONSTRAINT "{pk["name"]}"'))
                    conn.execute(text(
                        f"ALTER TABLE {t} ADD CONSTRAINT {t}_pkey PRIMARY KEY (system, name)"))
            for uc in insp.get_unique_constraints('nodes'):
                if uc.get('column_names') == ['snapshot_index'] and uc.get('name'):
                    conn.execute(text(f'ALTER TABLE nodes DROP CONSTRAINT "{uc["name"]}"'))
            for ix in insp.get_indexes('nodes'):
                if ix.get('unique') and ix.get('column_names') == ['snapshot_index']:
                    conn.execute(text(f'DROP INDEX IF EXISTS "{ix["name"]}"'))
            if 'uq_nodes_system_snapshot_index' not in {
                    uc.get('name') for uc in insp.get_unique_constraints('nodes')}:
                conn.execute(text(
                    "ALTER TABLE nodes ADD CONSTRAINT uq_nodes_system_snapshot_index "
                    "UNIQUE (system, snapshot_index)"))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS ix_queue_snapshots_system_timestamp "
                "ON queue_snapshots (system, timestamp)"))

    def _v1_6_sqlite(self, system_value: str) -> None:
        """SQLite cannot alter keys in place: rebuild queues/nodes/queue_snapshots.

        Runs on a raw DBAPI connection in autocommit mode with an explicit
        BEGIN/COMMIT: pysqlite's legacy implicit transactions otherwise commit
        the DDL while silently dropping the INSERT that copies the rows.
        """
        from sqlalchemy.schema import CreateIndex, CreateTable

        engine = self.db_manager.engine
        insp = inspect(engine)
        tables = set(insp.get_table_names())
        plan = []
        for t in self.V1_6_SYSTEM_TABLES:
            if t not in tables:
                continue
            cols = [c['name'] for c in insp.get_columns(t)]
            if 'system' in cols:
                plan.append((t, 'stamp', cols, []))
            elif t in ('queues', 'nodes', 'queue_snapshots'):
                plan.append((t, 'rebuild', cols, [ix['name'] for ix in insp.get_indexes(t)]))
            else:
                plan.append((t, 'add', cols, []))
        dialect = engine.dialect
        raw = engine.raw_connection()
        try:
            dbapi = raw.driver_connection
            prev = dbapi.isolation_level
            dbapi.isolation_level = None
            cur = dbapi.cursor()
            cur.execute("PRAGMA foreign_keys=OFF")
            cur.execute("BEGIN")
            try:
                for t, action, cols, old_ix in plan:
                    if action == 'rebuild':
                        mt = Base.metadata.tables[t]
                        cur.execute(f"ALTER TABLE {t} RENAME TO _v15_{t}")
                        for name in old_ix:
                            cur.execute(f'DROP INDEX IF EXISTS "{name}"')
                        cur.execute(str(CreateTable(mt).compile(dialect=dialect)))
                        for ix in mt.indexes:
                            cur.execute(str(CreateIndex(ix).compile(dialect=dialect)))
                        common = ", ".join(c for c in cols if c in mt.c)
                        cur.execute(f"INSERT INTO {t} ({common}, system) "
                                    f"SELECT {common}, ? FROM _v15_{t}", (system_value,))
                        cur.execute(f"DROP TABLE _v15_{t}")
                        continue
                    if action == 'add':
                        cur.execute(f"ALTER TABLE {t} ADD COLUMN system "
                                    f"VARCHAR(32) NOT NULL DEFAULT ''")
                        cur.execute(f"CREATE INDEX IF NOT EXISTS ix_{t}_system ON {t} (system)")
                    if system_value:
                        cur.execute(f"UPDATE {t} SET system = ? WHERE system = ''",
                                    (system_value,))
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
            finally:
                cur.execute("PRAGMA foreign_keys=ON")
                dbapi.isolation_level = prev
        finally:
            raw.close()

    # ------------------------------------------------------------------
    # T0 Backfill – populate exit_status + outcome_class for existing rows
    # ------------------------------------------------------------------

    def backfill_exit_status_and_outcome_class(
        self, batch_size: int = 5000, dry_run: bool = False
    ) -> Dict[str, Any]:
        """Backfill ``exit_status`` (parsed from ``raw_pbs_data.Exit_status``) and
        ``outcome_class`` (via :func:`~pbs_monitor.analytics.outcome_classifier.classify_exit`)
        for all existing jobs rows.

        **IMPORTANT – DB BACKUP:** This operation updates up to ~458 k rows.
        Take a database backup before running in production::

            pbs-monitor database backup

        The operation is **batched** (default 5 000 rows per transaction) and
        **idempotent** — rows that already have both ``exit_status`` and
        ``outcome_class`` populated are skipped automatically.

        Args:
            batch_size: Number of rows to update per transaction.
            dry_run:    When ``True`` the function scans and classifies but
                        does not write anything to the database.

        Returns:
            Dict with keys: ``updated``, ``skipped``, ``errors``, ``dry_run``.
        """
        import json as _json
        from ..analytics.outcome_classifier import classify_exit

        logger.info(
            "Starting T0 backfill: exit_status + outcome_class "
            f"(batch_size={batch_size}, dry_run={dry_run})"
        )
        if dry_run:
            logger.info("DRY RUN – no rows will be written")

        stats: Dict[str, Any] = {"updated": 0, "skipped": 0, "errors": 0, "dry_run": dry_run}

        def _parse_walltime_seconds(wt_str: Optional[str]) -> Optional[int]:
            """Parse HH:MM:SS → seconds.  Returns None on failure."""
            if not wt_str:
                return None
            try:
                parts = wt_str.strip().split(":")
                if len(parts) == 3:
                    h, m, s = parts
                    return int(h) * 3600 + int(m) * 60 + int(s)
            except (ValueError, AttributeError):
                pass
            return None

        with self.db_manager.get_session() as session:
            # Stream IDs in chunks to avoid loading 450k rows into RAM at once.
            offset = 0
            while True:
                rows = session.execute(
                    text(
                        "SELECT job_id, state, exit_status, outcome_class, "
                        "       actual_runtime_seconds, walltime, raw_pbs_data "
                        "FROM jobs "
                        "ORDER BY job_id "
                        f"LIMIT {batch_size} OFFSET {offset}"
                    )
                ).fetchall()

                if not rows:
                    break

                for row in rows:
                    job_id = row[0]
                    state = row[1]
                    db_exit_status = row[2]
                    db_outcome_class = row[3]
                    actual_runtime_seconds = row[4]
                    walltime_str = row[5]
                    raw_pbs_data = row[6]

                    # --- Parse exit_status from raw JSON if not already set ---
                    exit_status = db_exit_status
                    if exit_status is None and raw_pbs_data:
                        try:
                            raw = raw_pbs_data if isinstance(raw_pbs_data, dict) else _json.loads(raw_pbs_data)
                            # Use explicit None checks — exit_status 0 is falsy but valid
                            es_raw = raw.get("Exit_status")
                            if es_raw is None:
                                es_raw = raw.get("exit_status")
                            if es_raw is not None:
                                exit_status = int(es_raw)
                        except (ValueError, TypeError, _json.JSONDecodeError):
                            stats["errors"] += 1
                            logger.debug(f"job_id={job_id}: failed to parse Exit_status from raw_pbs_data")

                    # --- Classify ---
                    requested_walltime_seconds = _parse_walltime_seconds(walltime_str)
                    new_outcome_class = classify_exit(
                        state or "F",
                        exit_status,
                        actual_runtime_seconds=actual_runtime_seconds,
                        requested_walltime_seconds=requested_walltime_seconds,
                    )

                    # --- Skip if nothing changed ---
                    if exit_status == db_exit_status and new_outcome_class == db_outcome_class:
                        stats["skipped"] += 1
                        continue

                    if not dry_run:
                        session.execute(
                            text(
                                "UPDATE jobs "
                                "SET exit_status = :es, outcome_class = :oc "
                                "WHERE job_id = :job_id"
                            ),
                            {"es": exit_status, "oc": new_outcome_class, "job_id": job_id},
                        )

                    stats["updated"] += 1

                if not dry_run:
                    session.commit()

                offset += batch_size
                logger.info(
                    f"Backfill progress: offset={offset}, "
                    f"updated={stats['updated']}, skipped={stats['skipped']}, "
                    f"errors={stats['errors']}"
                )

        logger.info(f"T0 backfill complete: {stats}")
        return stats

    # ------------------------------------------------------------------
    # v1.3 Backfill – populate occupied_seconds for existing rows
    # ------------------------------------------------------------------

    def backfill_occupied_seconds(
        self, batch_size: int = 5000, dry_run: bool = False
    ) -> Dict[str, Any]:
        """Backfill ``occupied_seconds`` for existing jobs rows.

        Derives the value from PBS ``resources_used.walltime`` inside
        ``raw_pbs_data`` (the measured node-occupancy time, excluding HELD/QUEUED
        gaps for requeued jobs). When ``resources_used.walltime`` is absent but
        the job has an execution record (``exec_host``/``exec_vnode``), falls
        back to ``actual_runtime_seconds`` (elapsed span). Jobs that never ran
        (no run record) are left NULL — they occupied no nodes.

        **IMPORTANT – DB BACKUP:** updates up to ~458 k rows. Back up first
        (SQLite: ``pbs-monitor database backup``; Postgres: ``pg_dump``).

        Batched (default 5 000 rows/txn) and **idempotent** — only rows whose
        ``occupied_seconds`` is currently NULL are considered, so re-running
        touches nothing already populated.

        Args:
            batch_size: Rows per transaction.
            dry_run:    When True, scan and compute but write nothing.

        Returns:
            Dict with keys: ``updated``, ``skipped``, ``errors``, ``dry_run``.
        """
        import json as _json

        def _parse_duration_seconds(dur_str: Optional[str]) -> Optional[int]:
            """Parse HH:MM:SS or DD:HH:MM:SS → seconds. None on failure."""
            if not dur_str:
                return None
            try:
                parts = str(dur_str).strip().split(":")
                if len(parts) == 3:
                    h, m, s = parts
                    return int(h) * 3600 + int(m) * 60 + int(s)
                if len(parts) == 4:
                    d, h, m, s = parts
                    return int(d) * 86400 + int(h) * 3600 + int(m) * 60 + int(s)
            except (ValueError, AttributeError):
                pass
            return None

        logger.info(
            f"Starting v1.3 backfill: occupied_seconds "
            f"(batch_size={batch_size}, dry_run={dry_run})"
        )
        if dry_run:
            logger.info("DRY RUN – no rows will be written")

        stats: Dict[str, Any] = {"updated": 0, "skipped": 0, "errors": 0, "dry_run": dry_run}

        with self.db_manager.get_session() as session:
            # offset advances only past rows we LEAVE null (never-ran → skipped),
            # since updated rows drop out of the `occupied_seconds IS NULL`
            # filter on the next pass. This avoids reprocessing skipped rows
            # forever while still visiting every NULL row exactly once.
            offset = 0
            while True:
                rows = session.execute(
                    text(
                        "SELECT job_id, actual_runtime_seconds, raw_pbs_data "
                        "FROM jobs "
                        "WHERE occupied_seconds IS NULL "
                        "ORDER BY job_id "
                        f"LIMIT {batch_size} OFFSET {offset}"
                    )
                ).fetchall()

                if not rows:
                    break

                batch_updated = 0
                batch_skipped = 0
                for row in rows:
                    job_id = row[0]
                    actual_runtime_seconds = row[1]
                    raw_pbs_data = row[2]

                    occ: Optional[int] = None
                    ran = False
                    if raw_pbs_data:
                        try:
                            raw = (
                                raw_pbs_data
                                if isinstance(raw_pbs_data, dict)
                                else _json.loads(raw_pbs_data)
                            )
                            ru = raw.get("resources_used")
                            if isinstance(ru, dict):
                                ran = True
                                occ = _parse_duration_seconds(ru.get("walltime"))
                            if occ is None and (raw.get("exec_host") or raw.get("exec_vnode")):
                                ran = True
                        except (ValueError, TypeError, _json.JSONDecodeError):
                            stats["errors"] += 1
                            logger.debug(f"job_id={job_id}: failed to parse raw_pbs_data")

                    # Fallback to elapsed span only when the job actually ran.
                    if occ is None and ran:
                        occ = actual_runtime_seconds

                    if occ is None:
                        # Job never occupied nodes; leave NULL (contributes zero
                        # to utilization). Skipped rows stay in the NULL filter,
                        # so we page past them via offset.
                        batch_skipped += 1
                        continue

                    if not dry_run:
                        session.execute(
                            text(
                                "UPDATE jobs SET occupied_seconds = :occ "
                                "WHERE job_id = :job_id"
                            ),
                            {"occ": int(occ), "job_id": job_id},
                        )
                    batch_updated += 1

                if not dry_run and batch_updated:
                    session.commit()

                stats["updated"] += batch_updated
                stats["skipped"] += batch_skipped

                # In dry-run nothing is written, so NO rows leave the filter →
                # advance past the whole batch. In a real run, updated rows drop
                # out of the filter, so only skipped rows remain before this
                # window → advance by batch_skipped.
                offset += len(rows) if dry_run else batch_skipped

                logger.info(
                    f"occupied_seconds backfill progress: "
                    f"updated={stats['updated']}, skipped={stats['skipped']}, "
                    f"errors={stats['errors']}"
                )

        logger.info(f"v1.3 occupied_seconds backfill complete: {stats}")
        return stats

    # ------------------------------------------------------------------
    # v1.4 Backfill – populate run_count for existing rows
    # ------------------------------------------------------------------

    def backfill_run_count(
        self, batch_size: int = 5000, dry_run: bool = False
    ) -> Dict[str, Any]:
        """Backfill ``run_count`` for existing jobs rows.

        Reads PBS ``run_count`` from ``raw_pbs_data``. When the key is absent but
        the job has a run record (``resources_used``/``exec_host``/``exec_vnode``)
        it defaults to 1 (ran at least once). Jobs with no run signal at all are
        left NULL.

        **IMPORTANT – DB BACKUP:** updates up to ~458 k rows. Back up first
        (SQLite: ``pbs-monitor database backup``; Postgres: ``pg_dump``).

        Batched (default 5 000 rows/txn) and **idempotent** — only rows whose
        ``run_count`` is currently NULL are considered, so re-running touches
        nothing already populated.

        Args:
            batch_size: Rows per transaction.
            dry_run:    When True, scan and compute but write nothing.

        Returns:
            Dict with keys: ``updated``, ``skipped``, ``errors``, ``dry_run``.
        """
        import json as _json

        logger.info(
            f"Starting v1.4 backfill: run_count "
            f"(batch_size={batch_size}, dry_run={dry_run})"
        )
        if dry_run:
            logger.info("DRY RUN – no rows will be written")

        stats: Dict[str, Any] = {"updated": 0, "skipped": 0, "errors": 0, "dry_run": dry_run}

        with self.db_manager.get_session() as session:
            offset = 0
            while True:
                rows = session.execute(
                    text(
                        "SELECT job_id, raw_pbs_data "
                        "FROM jobs "
                        "WHERE run_count IS NULL "
                        "ORDER BY job_id "
                        f"LIMIT {batch_size} OFFSET {offset}"
                    )
                ).fetchall()

                if not rows:
                    break

                batch_updated = 0
                batch_skipped = 0
                for row in rows:
                    job_id = row[0]
                    raw_pbs_data = row[1]

                    rc: Optional[int] = None
                    if raw_pbs_data:
                        try:
                            raw = (
                                raw_pbs_data
                                if isinstance(raw_pbs_data, dict)
                                else _json.loads(raw_pbs_data)
                            )
                            rc_raw = raw.get("run_count")
                            if rc_raw is not None:
                                rc = int(rc_raw)
                            elif (
                                raw.get("resources_used")
                                or raw.get("exec_host")
                                or raw.get("exec_vnode")
                            ):
                                # Ran at least once but PBS didn't record an
                                # explicit run_count → single attempt.
                                rc = 1
                        except (ValueError, TypeError, _json.JSONDecodeError):
                            stats["errors"] += 1
                            logger.debug(f"job_id={job_id}: failed to parse run_count from raw_pbs_data")

                    if rc is None:
                        # No run signal at all; leave NULL. Skipped rows stay in
                        # the NULL filter, so we page past them via offset.
                        batch_skipped += 1
                        continue

                    if not dry_run:
                        session.execute(
                            text(
                                "UPDATE jobs SET run_count = :rc "
                                "WHERE job_id = :job_id"
                            ),
                            {"rc": int(rc), "job_id": job_id},
                        )
                    batch_updated += 1

                if not dry_run and batch_updated:
                    session.commit()

                stats["updated"] += batch_updated
                stats["skipped"] += batch_skipped

                # In dry-run nothing is written, so NO rows leave the filter →
                # advance past the whole batch. In a real run, updated rows drop
                # out of the filter, so only skipped rows remain → advance by
                # batch_skipped.
                offset += len(rows) if dry_run else batch_skipped

                logger.info(
                    f"run_count backfill progress: "
                    f"updated={stats['updated']}, skipped={stats['skipped']}, "
                    f"errors={stats['errors']}"
                )

        logger.info(f"v1.4 run_count backfill complete: {stats}")
        return stats

    def validate_schema(self) -> Dict[str, Any]:
        """Validate database schema"""
        validation_results = {
            'valid': True,
            'errors': [],
            'warnings': [],
            'table_status': {}
        }
        
        try:
            existing_tables = self.get_existing_tables()
            required_tables = self.get_required_tables()
            
            # Check for missing tables
            missing_tables = set(required_tables) - set(existing_tables)
            if missing_tables:
                validation_results['valid'] = False
                validation_results['errors'].append(f"Missing tables: {', '.join(missing_tables)}")
            
            # Check for extra tables
            extra_tables = set(existing_tables) - set(required_tables)
            if extra_tables:
                validation_results['warnings'].append(f"Extra tables found: {', '.join(extra_tables)}")
            
            # Check each required table
            for table in required_tables:
                if table in existing_tables:
                    validation_results['table_status'][table] = 'exists'
                else:
                    validation_results['table_status'][table] = 'missing'
            
            # Check table structures
            if validation_results['valid']:
                self._validate_table_structures(validation_results)
                
        except Exception as e:
            validation_results['valid'] = False
            validation_results['errors'].append(f"Schema validation error: {str(e)}")
        
        return validation_results
    
    def _validate_table_structures(self, validation_results: Dict[str, Any]) -> None:
        """Validate table structures against models"""
        try:
            inspector = inspect(self.db_manager.engine)
            
            # Check key columns for each table
            table_checks = {
                'jobs': ['job_id', 'job_name', 'owner', 'state', 'queue'],
                'job_history': ['id', 'job_id', 'timestamp', 'state'],
                'queues': ['name', 'queue_type', 'max_running'],
                'queue_snapshots': ['id', 'queue_name', 'timestamp', 'state'],
                'nodes': ['name', 'ncpus', 'memory_gb', 'snapshot_index'],
                'node_snapshots': ['id', 'timestamp', 'snapshot_data', 'node_count'],
                'system_snapshots': ['id', 'timestamp', 'total_jobs'],
                'data_collection_log': ['id', 'timestamp', 'collection_type', 'status']
            }
            
            for table_name, required_columns in table_checks.items():
                if table_name in inspector.get_table_names():
                    existing_columns = [col['name'] for col in inspector.get_columns(table_name)]
                    missing_columns = set(required_columns) - set(existing_columns)
                    
                    if missing_columns:
                        validation_results['valid'] = False
                        validation_results['errors'].append(
                            f"Table '{table_name}' missing columns: {', '.join(missing_columns)}"
                        )
                    
        except Exception as e:
            validation_results['errors'].append(f"Table structure validation error: {str(e)}")
    
    def backup_database(self, backup_path: Optional[str] = None) -> str:
        """Create database backup (SQLite only)"""
        database_url = self.db_manager._get_database_url()
        
        if not database_url.startswith('sqlite:'):
            raise ValueError("Database backup only supported for SQLite databases")
        
        # Extract database file path
        db_path = database_url.replace('sqlite:///', '')
        db_path = os.path.expanduser(db_path)
        
        if not os.path.exists(db_path):
            raise FileNotFoundError(f"Database file not found: {db_path}")
        
        # Create backup path
        if backup_path is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            backup_path = f"{db_path}.backup_{timestamp}"
        
        # Copy database file
        import shutil
        shutil.copy2(db_path, backup_path)
        
        logger.info(f"Database backed up to: {backup_path}")
        return backup_path
    
    def restore_database(self, backup_path: str) -> None:
        """Restore database from backup (SQLite only)"""
        database_url = self.db_manager._get_database_url()
        
        if not database_url.startswith('sqlite:'):
            raise ValueError("Database restore only supported for SQLite databases")
        
        if not os.path.exists(backup_path):
            raise FileNotFoundError(f"Backup file not found: {backup_path}")
        
        # Extract database file path
        db_path = database_url.replace('sqlite:///', '')
        db_path = os.path.expanduser(db_path)
        
        # Close existing connections
        self.db_manager.close()
        
        # Restore database file
        import shutil
        shutil.copy2(backup_path, db_path)
        
        # Reinitialize database manager
        self.db_manager.initialize()
        
        logger.info(f"Database restored from: {backup_path}")
    
    def clean_old_data(self, job_history_days: int = 365, 
                      snapshot_days: int = 90) -> Dict[str, int]:
        """Clean old data according to retention policies"""
        logger.info("Cleaning old data...")
        
        cleanup_results = {
            'job_history_deleted': 0,
            'queue_snapshots_deleted': 0,
            'node_snapshots_deleted': 0,
            'system_snapshots_deleted': 0
        }
        
        try:
            with self.db_manager.get_session() as session:
                # Clean old job history
                job_history_cutoff = datetime.now() - timedelta(days=job_history_days)
                job_history_deleted = session.query(JobHistory).filter(
                    JobHistory.timestamp < job_history_cutoff
                ).delete()
                cleanup_results['job_history_deleted'] = job_history_deleted
                
                # Clean old snapshots
                snapshot_cutoff = datetime.now() - timedelta(days=snapshot_days)
                
                queue_snapshots_deleted = session.query(QueueSnapshot).filter(
                    QueueSnapshot.timestamp < snapshot_cutoff
                ).delete()
                cleanup_results['queue_snapshots_deleted'] = queue_snapshots_deleted
                
                node_snapshots_deleted = session.query(NodeSnapshot).filter(
                    NodeSnapshot.timestamp < snapshot_cutoff
                ).delete()
                cleanup_results['node_snapshots_deleted'] = node_snapshots_deleted
                
                system_snapshots_deleted = session.query(SystemSnapshot).filter(
                    SystemSnapshot.timestamp < snapshot_cutoff
                ).delete()
                cleanup_results['system_snapshots_deleted'] = system_snapshots_deleted
                
                session.commit()
                
                logger.info(f"Cleanup completed: {cleanup_results}")
                
        except Exception as e:
            logger.error(f"Data cleanup failed: {str(e)}")
            raise
        
        return cleanup_results
    
    def get_database_info(self) -> Dict[str, Any]:
        """Get database information"""
        info = {
            'database_url': self.db_manager._mask_url(self.db_manager._get_database_url()),
            'schema_version': self.check_schema_version(),
            'tables': self.get_existing_tables(),
            'database_size': self.db_manager.get_database_size(),
            'validation': self.validate_schema()
        }
        
        # Add table row counts
        try:
            with self.db_manager.get_session() as session:
                info['table_counts'] = {}
                for table in self.get_required_tables():
                    if table in info['tables']:
                        count = session.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
                        info['table_counts'][table] = count
        except Exception as e:
            logger.error(f"Failed to get table counts: {str(e)}")
            info['table_counts'] = {}
        
        return info

# Convenience functions for CLI and scripts

def initialize_database(config: Optional[Config] = None) -> None:
    """Initialize database with fresh schema"""
    migration = DatabaseMigration(config)
    migration.create_fresh_database()

def migrate_database(config: Optional[Config] = None) -> None:
    """Migrate database to latest schema version"""
    migration = DatabaseMigration(config)
    migration.migrate_to_latest()

def validate_database(config: Optional[Config] = None) -> Dict[str, Any]:
    """Validate database schema"""
    migration = DatabaseMigration(config)
    return migration.validate_schema()

def backup_database(backup_path: Optional[str] = None, config: Optional[Config] = None) -> str:
    """Backup database"""
    migration = DatabaseMigration(config)
    return migration.backup_database(backup_path)

def restore_database(backup_path: str, config: Optional[Config] = None) -> None:
    """Restore database from backup"""
    migration = DatabaseMigration(config)
    migration.restore_database(backup_path)

def clean_old_data(job_history_days: int = 365, snapshot_days: int = 90, 
                   config: Optional[Config] = None) -> Dict[str, int]:
    """Clean old data from database"""
    migration = DatabaseMigration(config)
    return migration.clean_old_data(job_history_days, snapshot_days)

def get_database_info(config: Optional[Config] = None) -> Dict[str, Any]:
    """Get database information"""
    migration = DatabaseMigration(config)
    return migration.get_database_info()


def backfill_exit_status_and_outcome_class(
    batch_size: int = 5000,
    dry_run: bool = False,
    config: Optional[Config] = None,
) -> Dict[str, Any]:
    """Run T0 backfill: populate exit_status + outcome_class for existing jobs rows.

    **IMPORTANT – DB BACKUP FIRST:** This updates up to ~458 k rows.
    Run ``pbs-monitor database backup`` before calling this on production data.
    """
    migration = DatabaseMigration(config)
    return migration.backfill_exit_status_and_outcome_class(
        batch_size=batch_size, dry_run=dry_run
    )


def backfill_occupied_seconds(
    batch_size: int = 5000,
    dry_run: bool = False,
    config: Optional[Config] = None,
) -> Dict[str, Any]:
    """Run v1.3 backfill: populate occupied_seconds for existing jobs rows.

    Derives node-occupancy time from PBS ``resources_used.walltime`` in
    ``raw_pbs_data``. Requires the v1.3 migration (occupied_seconds column) to
    have run first.

    **IMPORTANT – DB BACKUP FIRST:** updates up to ~458 k rows. Back up first
    (SQLite: ``pbs-monitor database backup``; Postgres: ``pg_dump``).
    """
    migration = DatabaseMigration(config)
    return migration.backfill_occupied_seconds(
        batch_size=batch_size, dry_run=dry_run
    )


def backfill_run_count(
    batch_size: int = 5000,
    dry_run: bool = False,
    config: Optional[Config] = None,
) -> Dict[str, Any]:
    """Run v1.4 backfill: populate run_count for existing jobs rows.

    Reads PBS ``run_count`` from ``raw_pbs_data``. Requires the v1.4 migration
    (run_count column) to have run first.

    **IMPORTANT – DB BACKUP FIRST:** updates up to ~458 k rows. Back up first
    (SQLite: ``pbs-monitor database backup``; Postgres: ``pg_dump``).
    """
    migration = DatabaseMigration(config)
    return migration.backfill_run_count(
        batch_size=batch_size, dry_run=dry_run
    )


def backfill_system(
    system_value: str,
    batch_size: int = 5000,
    dry_run: bool = False,
    overwrite: bool = False,
    config: Optional[Config] = None,
) -> Dict[str, Any]:
    """Run v1.5 backfill: stamp ``system`` on existing jobs rows.

    ``system`` is not derivable from raw PBS data, so ``system_value`` must be
    supplied (typically from ``pbs.system`` config). Requires the v1.5
    migration (system column) to have run first.

    **IMPORTANT – DB BACKUP FIRST:** updates up to ~458 k rows. Back up first
    (SQLite: ``pbs-monitor database backup``; Postgres: ``pg_dump``).
    """
    migration = DatabaseMigration(config)
    return migration.backfill_system(
        system_value=system_value,
        batch_size=batch_size,
        dry_run=dry_run,
        overwrite=overwrite,
    )

