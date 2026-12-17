"""Regression guards for the independent review of the v1.6 multi-cluster work."""
from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from pbs_monitor.config import Config
from pbs_monitor.database.models import Base, Job, JobState, SystemSnapshot
from pbs_monitor.database.migrations import DatabaseMigration
from pbs_monitor.database.repositories import JobRepository
from pbs_monitor.database.system_scope import install_system_scope
from pbs_monitor.notifications import rules


def test_env_selects_cluster_for_every_component(monkeypatch):
    monkeypatch.setenv("PBS_MONITOR_SYSTEM", "aurora")
    assert Config("/nonexistent").pbs.system == "aurora"


def _scoped(engine, system):
    f = sessionmaker(bind=engine)
    install_system_scope(f, system)
    return f


def test_reconciliation_core_statements_respect_scope(tmp_path, monkeypatch):
    monkeypatch.delenv("PBS_MONITOR_SYSTEM", raising=False)
    cfg = Config("/nonexistent")
    cfg.database.url = f"sqlite:///{tmp_path / 'db.sqlite'}"
    cfg.pbs.system = "aurora"
    repo = JobRepository(cfg)
    repo._db_manager.create_tables()
    raw = sessionmaker(bind=repo._db_manager.engine)()
    raw.add_all([Job(job_id="p.1", system="polaris", state=JobState.UNKNOWN_END),
                 Job(job_id="a.1", system="aurora", state=JobState.UNKNOWN_END)])
    raw.commit()
    repo.apply_reconciliation_batch(
        to_insert=[{"job_id": "new.1", "state": "F", "system": "polaris"}],
        to_repair=[{"job_id": "p.1", "state": "F"}, {"job_id": "a.1", "state": "F"}])
    rows = dict(raw.execute(text("SELECT job_id, state || '/' || system FROM jobs")).all())
    assert rows["p.1"] == "UNKNOWN_END/polaris"    # other cluster untouched
    assert rows["a.1"].endswith("/aurora") and not rows["a.1"].startswith("UNKNOWN")
    assert rows["new.1"].endswith("/aurora")       # Core insert attributed to scope


def test_notification_raw_sql_is_scoped():
    e = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(e)
    now = datetime.utcnow()
    for system, avail in (("aurora", 0), ("polaris", 550)):
        s = _scoped(e, system)()
        s.add(SystemSnapshot(timestamp=now - timedelta(hours=2), total_nodes=560,
                             available_nodes=550))
        s.add(SystemSnapshot(timestamp=now - timedelta(minutes=1 if system == "polaris" else 5),
                             total_nodes=560, available_nodes=avail))
        s.commit()

    class Cfg:
        cluster_label = "x"
        notifications = {"rules": {"down_node_surge": {"min_unavailable": 30}}}

    # Polaris' newest snapshot is the globally latest and is healthy; Aurora's own
    # latest shows a surge.  The Aurora-scoped rule must see Aurora's data.
    assert rules.down_node_surge(_scoped(e, "aurora")(), Cfg(), now) is not None
    assert rules.down_node_surge(_scoped(e, "polaris")(), Cfg(), now) is None


def test_v1_6_migration_fails_closed_without_system(tmp_path, monkeypatch):
    monkeypatch.delenv("PBS_MONITOR_SYSTEM", raising=False)
    cfg = Config("/nonexistent")
    cfg.database.url = f"sqlite:///{tmp_path / 'db.sqlite'}"
    mig = DatabaseMigration(cfg)
    mig.db_manager.initialize()
    with mig.db_manager.engine.begin() as c:
        c.execute(text("CREATE TABLE jobs (job_id VARCHAR PRIMARY KEY, system VARCHAR)"))
        c.execute(text("INSERT INTO jobs VALUES ('1', 'aurora')"))
    with pytest.raises(RuntimeError, match="needs pbs.system"):
        mig.migrate_to_v1_6_system_tables()
