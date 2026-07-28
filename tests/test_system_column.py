"""Tests for the v1.5 ``system`` column (multi-cluster source-machine tagging).

Covers:
  - migrate_to_v1_5_system adds the column + index (idempotent)
  - check_schema_version reports 1.5.0
  - backfill_system stamps NULL rows, is idempotent, honours overwrite
  - JobConverter stamps system at ingest from config
"""

import pytest
from sqlalchemy import inspect, text

from pbs_monitor.config import Config
from pbs_monitor.database.migrations import DatabaseMigration


def _mk_migration(tmp_path, name="sys.db"):
    db = tmp_path / name
    cfg = Config()
    cfg.database.url = f"sqlite:///{db}"
    return DatabaseMigration(cfg), cfg


class TestMigrationV15:
    def test_fresh_db_has_system_and_reports_v15(self, tmp_path):
        m, _ = _mk_migration(tmp_path)
        m.create_fresh_database()
        cols = [c["name"] for c in inspect(m.db_manager.engine).get_columns("jobs")]
        assert "system" in cols
        assert m.check_schema_version() == "1.5.0"

    def test_migrate_adds_column_and_idempotent(self, tmp_path):
        m, _ = _mk_migration(tmp_path, "v15mig.db")
        # Build a jobs table WITHOUT the system column (simulate v1.4 state).
        with m.db_manager.get_session() as s:
            s.execute(text(
                "CREATE TABLE jobs (job_id VARCHAR(100) PRIMARY KEY, "
                "owner VARCHAR(50), state VARCHAR(20), run_count INTEGER)"
            ))
            s.commit()
        assert m.check_schema_version() == "1.4.0"

        m.migrate_to_v1_5_system()
        cols = [c["name"] for c in inspect(m.db_manager.engine).get_columns("jobs")]
        assert "system" in cols
        assert m.check_schema_version() == "1.5.0"

        # Idempotent: running again must not raise.
        m.migrate_to_v1_5_system()
        m.migrate_to_v1_5_system()


class TestBackfillSystem:
    def _seed(self, m, n=10):
        with m.db_manager.get_session() as s:
            for i in range(n):
                s.execute(
                    text("INSERT INTO jobs (job_id, owner, state) "
                         "VALUES (:jid, 'u', 'FINISHED')"),
                    {"jid": f"j{i}.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov"},
                )
            s.commit()

    def test_backfill_stamps_null_rows_and_is_idempotent(self, tmp_path):
        m, _ = _mk_migration(tmp_path, "bf.db")
        m.create_fresh_database()
        self._seed(m, 10)

        res = m.backfill_system("aurora", batch_size=3)
        assert res["updated"] == 10
        assert res["errors"] == 0

        with m.db_manager.get_session() as s:
            n_aurora = s.execute(
                text("SELECT count(*) FROM jobs WHERE system = 'aurora'")
            ).scalar()
        assert n_aurora == 10

        # Second run touches nothing (NULL-only filter).
        res2 = m.backfill_system("aurora", batch_size=3)
        assert res2["updated"] == 0

    def test_overwrite_restamps_all(self, tmp_path):
        m, _ = _mk_migration(tmp_path, "ow.db")
        m.create_fresh_database()
        self._seed(m, 5)
        m.backfill_system("aurora")
        # Overwrite to a different value.
        res = m.backfill_system("polaris", overwrite=True)
        assert res["updated"] == 5
        with m.db_manager.get_session() as s:
            n = s.execute(
                text("SELECT count(*) FROM jobs WHERE system = 'polaris'")
            ).scalar()
        assert n == 5

    def test_empty_system_value_raises(self, tmp_path):
        m, _ = _mk_migration(tmp_path, "empty.db")
        m.create_fresh_database()
        with pytest.raises(ValueError):
            m.backfill_system("")
        with pytest.raises(ValueError):
            m.backfill_system("   ")

    def test_dry_run_writes_nothing(self, tmp_path):
        m, _ = _mk_migration(tmp_path, "dry.db")
        m.create_fresh_database()
        self._seed(m, 4)
        res = m.backfill_system("aurora", dry_run=True)
        assert res["dry_run"] is True
        with m.db_manager.get_session() as s:
            n_null = s.execute(
                text("SELECT count(*) FROM jobs WHERE system IS NULL")
            ).scalar()
        assert n_null == 4  # nothing written


class TestIngestStampsSystem:
    def _make_pbs_job(self):
        from datetime import datetime
        from pbs_monitor.models.job import PBSJob, JobState
        return PBSJob(
            job_id="123.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov",
            job_name="t", owner="u", state=JobState.FINISHED, queue="prod",
            nodes=1, submit_time=datetime(2026, 1, 1),
        )

    def test_converter_stamps_system_from_config(self):
        from pbs_monitor.database.model_converters import ModelConverters
        mc = ModelConverters(system="aurora")
        db_job = mc.job.to_database(self._make_pbs_job())
        assert db_job.system == "aurora"

    def test_converter_none_system_leaves_null(self):
        from pbs_monitor.database.model_converters import ModelConverters
        mc = ModelConverters()  # no system
        db_job = mc.job.to_database(self._make_pbs_job())
        assert db_job.system is None
