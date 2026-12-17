"""v1.6 on real PostgreSQL: migrate a v1.5-shaped DB in place, then two clusters share it."""
import os
import shutil

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from sqlalchemy import inspect, text  # noqa: E402

from tests.test_ingest_postgres import Cluster  # noqa: E402

pytestmark = pytest.mark.skipif(
    shutil.which("initdb") is None or os.environ.get("PBS_INGEST_TEST_SKIP_PG") == "1",
    reason="needs local PostgreSQL binaries")


@pytest.fixture(scope="module")
def pg():
    c = Cluster()
    conn = psycopg2.connect(c.dsn(db="postgres"))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("CREATE DATABASE v15_test")
    conn.close()
    yield c
    c.destroy()


def _cfg(pg, system):
    from pbs_monitor.config import Config
    cfg = Config("/nonexistent")
    cfg.database.url = "postgresql://owner@127.0.0.1:%d/v15_test" % pg.port
    cfg.pbs.system = system
    return cfg


SYSTEM_TABLES = (
    "queues", "queue_snapshots", "nodes", "node_snapshots", "system_snapshots",
    "reservations", "reservation_history", "reservation_utilization",
    "data_collection_log", "history_reconciliation_log",
)

# Full current schema stripped back to the exact v1.5 keys and columns, so the
# migration is exercised against every real column, not a hand-written subset.
DOWNGRADE_TO_V15 = [
    "ALTER TABLE queues DROP CONSTRAINT queues_pkey",
    "ALTER TABLE nodes DROP CONSTRAINT nodes_pkey",
    "ALTER TABLE nodes DROP CONSTRAINT uq_nodes_system_snapshot_index",
    *[f"ALTER TABLE {t} DROP COLUMN system" for t in SYSTEM_TABLES],
    "ALTER TABLE queues ADD PRIMARY KEY (name)",
    "ALTER TABLE nodes ADD PRIMARY KEY (name)",
    "ALTER TABLE nodes ADD CONSTRAINT nodes_snapshot_index_key UNIQUE (snapshot_index)",
    "ALTER TABLE queue_snapshots ADD CONSTRAINT queue_snapshots_queue_name_fkey"
    " FOREIGN KEY (queue_name) REFERENCES queues(name)",
    "INSERT INTO queues (name, max_running) VALUES ('debug', 5)",
    "INSERT INTO queue_snapshots (queue_name, running_jobs) VALUES ('debug', 3)",
    "INSERT INTO nodes (name, snapshot_index) VALUES ('x3000c0s1b0n0', 0)",
    "INSERT INTO data_collection_log (collection_type, status)"
    " VALUES ('daemon', 'SUCCESS')",
]


def test_pg_v16_migration_then_two_systems(pg):
    from pbs_monitor.database.migrations import DatabaseMigration
    from pbs_monitor.database.models import Node, Queue
    from pbs_monitor.database.repositories import NodeRepository, QueueRepository

    from pbs_monitor.database.models import Base
    from sqlalchemy import create_engine
    eng = create_engine(_cfg(pg, None).database.url)
    Base.metadata.create_all(eng)
    eng.dispose()
    conn = psycopg2.connect(pg.dsn(db="v15_test"))
    with conn, conn.cursor() as cur:
        for stmt in DOWNGRADE_TO_V15:
            cur.execute(stmt)
    conn.close()

    m = DatabaseMigration(_cfg(pg, "polaris"))
    assert m.check_schema_version() == "1.5.0"
    m.migrate_to_latest()
    assert m.check_schema_version() == "1.6.0"
    m.migrate_to_latest()  # idempotent
    insp = inspect(m.db_manager.engine)
    assert insp.get_pk_constraint("queues")["constrained_columns"] == ["system", "name"]
    assert insp.get_pk_constraint("nodes")["constrained_columns"] == ["system", "name"]
    assert not [fk for fk in insp.get_foreign_keys("queue_snapshots")
                if fk["referred_table"] == "queues"]
    with m.db_manager.engine.connect() as c:
        assert c.execute(text("SELECT system, max_running FROM queues")).all() == [("polaris", 5)]
        assert c.execute(text("SELECT system FROM queue_snapshots")).scalar() == "polaris"
        assert c.execute(text("SELECT system FROM data_collection_log")).scalar() == "polaris"
    m.db_manager.engine.dispose()

    # Aurora now writes the same queue name and a colliding node snapshot index.
    a_cfg = _cfg(pg, "aurora")
    QueueRepository(a_cfg).upsert_queues([Queue(name="debug", max_running=9)])
    nrepo = NodeRepository(a_cfg)
    nrepo.upsert_nodes([Node(name="x4000c0s0b0n0")])
    assert nrepo.get_node_index_map() == {"x4000c0s0b0n0": 0}
    assert NodeRepository(_cfg(pg, "polaris")).get_node_index_map() == {"x3000c0s1b0n0": 0}
    p_repo = QueueRepository(_cfg(pg, "polaris"))
    with p_repo.get_session() as s:
        assert [(q.system, q.max_running) for q in s.query(Queue).all()] == [("polaris", 5)]
