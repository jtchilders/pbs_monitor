"""v1.6: supporting tables are multi-cluster safe in the combined database."""
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, func, inspect, text
from sqlalchemy.orm import sessionmaker

from pbs_monitor.config import Config
from pbs_monitor.database.migrations import DatabaseMigration
from pbs_monitor.database.models import (
    Base, DataCollectionLog, DataCollectionStatus, Node, NodeSnapshot, Queue, QueueSnapshot,
    SystemSnapshot,
)
from pbs_monitor.database.repositories import NodeRepository, QueueRepository
from pbs_monitor.database.system_scope import install_system_scope
from pbs_monitor.web.analytics_cache import AnalyticsCache, make_cache


def _engine():
    e = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(e)
    return e


def _scoped(engine, system):
    f = sessionmaker(bind=engine)
    install_system_scope(f, system)
    return f


def test_same_queue_name_coexists_per_system():
    e = _engine()
    for system, max_run in (("aurora", 1), ("polaris", 2)):
        s = _scoped(e, system)()
        s.add(Queue(name="debug", max_running=max_run))
        s.add(QueueSnapshot(queue_name="debug", running_jobs=max_run))
        s.commit()
        s.close()
    pol = _scoped(e, "polaris")()
    q = pol.query(Queue).filter(Queue.name == "debug").one()
    assert (q.system, q.max_running) == ("polaris", 2)
    assert [sn.running_jobs for sn in q.snapshots] == [2]  # relationship joins on system
    assert pol.query(func.count(QueueSnapshot.id)).scalar() == 1
    raw = sessionmaker(bind=e)()
    assert raw.query(Queue).count() == 2


def test_writes_are_stamped_and_cross_system_writes_refused():
    e = _engine()
    s = _scoped(e, "aurora")()
    s.add(DataCollectionLog(collection_type="t", status=DataCollectionStatus.SUCCESS))
    s.add(SystemSnapshot(total_jobs=1))
    s.commit()
    raw = sessionmaker(bind=e)()
    assert {r.system for r in raw.query(DataCollectionLog)} == {"aurora"}
    assert {r.system for r in raw.query(SystemSnapshot)} == {"aurora"}
    s.add(Queue(name="x", system="polaris"))
    with pytest.raises(ValueError, match="refusing to write"):
        s.commit()


def test_bulk_update_is_scoped():
    e = _engine()
    for system in ("aurora", "polaris"):
        s = _scoped(e, system)()
        s.add(Queue(name="prod", is_active=True))
        s.commit()
    s = _scoped(e, "aurora")()
    s.query(Queue).update({Queue.is_active: False}, synchronize_session=False)
    s.commit()
    raw = sessionmaker(bind=e)()
    assert {(q.system, q.is_active) for q in raw.query(Queue)} == {
        ("aurora", False), ("polaris", True)}


def _cfg(tmp_path, system=None, name="db.sqlite"):
    cfg = Config("/nonexistent")
    cfg.database.url = f"sqlite:///{tmp_path / name}"
    cfg.pbs.system = system
    return cfg


def test_repositories_scope_node_snapshot_indices(tmp_path):
    """Compact node snapshots index nodes per cluster from 0."""
    db = tmp_path / "shared.sqlite"
    for system, names in (("aurora", ["x4000a", "x4000b"]), ("polaris", ["x3000a"])):
        cfg = _cfg(tmp_path, system, "shared.sqlite")
        repo = NodeRepository(cfg)
        repo._db_manager.create_tables()
        repo.upsert_nodes([Node(name=n) for n in names])
        assert repo.get_node_index_map() == {n: i for i, n in enumerate(names)}
        QueueRepository(cfg).upsert_queues([Queue(name="debug")])
        repo._db_manager.engine.dispose()
    e = create_engine(f"sqlite:///{db}")
    with e.connect() as c:
        assert c.execute(text("SELECT count(*) FROM queues WHERE name='debug'")).scalar() == 2
        assert c.execute(text("SELECT count(*) FROM nodes")).scalar() == 3


def test_v1_6_sqlite_migration_from_v1_5(tmp_path):
    path = tmp_path / "v15.sqlite"
    e = create_engine(f"sqlite:///{path}")
    with e.begin() as c:  # minimal v1.5 shape for the re-keyed tables
        c.execute(text("CREATE TABLE jobs (job_id VARCHAR(100) PRIMARY KEY, system VARCHAR(32),"
                       " run_count INTEGER, occupied_seconds INTEGER, outcome_class VARCHAR(32))"))
        c.execute(text("CREATE TABLE queues (name VARCHAR(100) PRIMARY KEY, max_running INTEGER)"))
        c.execute(text("CREATE TABLE queue_snapshots (id INTEGER PRIMARY KEY, queue_name"
                       " VARCHAR(100) REFERENCES queues(name), running_jobs INTEGER)"))
        c.execute(text("CREATE TABLE nodes (name VARCHAR(100) PRIMARY KEY,"
                       " snapshot_index INTEGER UNIQUE)"))
        c.execute(text("CREATE TABLE data_collection_log (id INTEGER PRIMARY KEY,"
                       " collection_type VARCHAR(50))"))
        c.execute(text("INSERT INTO queues VALUES ('debug', 5)"))
        c.execute(text("INSERT INTO queue_snapshots VALUES (1, 'debug', 3)"))
        c.execute(text("INSERT INTO nodes VALUES ('n0', 0)"))
        c.execute(text("INSERT INTO data_collection_log VALUES (1, 'daemon')"))
    e.dispose()
    m = DatabaseMigration(_cfg(tmp_path, "aurora", "v15.sqlite"))
    assert m.check_schema_version() == "1.5.0"
    m.migrate_to_latest()
    assert m.check_schema_version() == "1.6.0"
    m.migrate_to_latest()  # idempotent
    insp = inspect(m.db_manager.engine)
    assert insp.get_pk_constraint("queues")["constrained_columns"] == ["system", "name"]
    assert insp.get_pk_constraint("nodes")["constrained_columns"] == ["system", "name"]
    with m.db_manager.engine.connect() as c:
        assert c.execute(text("SELECT system, name, max_running FROM queues")).all() == [
            ("aurora", "debug", 5)]
        assert c.execute(text("SELECT system, queue_name FROM queue_snapshots")).all() == [
            ("aurora", "debug")]
        assert c.execute(text("SELECT system FROM data_collection_log")).scalar() == "aurora"
        # a second cluster can now insert the same queue name and node index
        c.execute(text("INSERT INTO queues (system, name) VALUES ('polaris', 'debug')"))
        c.execute(text("INSERT INTO nodes (system, name, snapshot_index) VALUES ('polaris','p0',0)"))


def test_analytics_cache_keys_are_namespaced(tmp_path):
    url = f"sqlite:///{tmp_path / 'm.sqlite'}"
    a, p, none = (make_cache(url, namespace=n) for n in ("aurora", "polaris", None))
    params = {"endpoint": "x", "days": 7}
    assert len({a.make_key(params), p.make_key(params), none.make_key(params)}) == 3
    assert AnalyticsCache(None).make_key(params) == none.make_key(params)
