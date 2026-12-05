"""End-to-end: raw ingest store -> applier -> production tables (throwaway PostgreSQL)."""
import json
import os
import shutil
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from pbs_monitor.ingest import protocol  # noqa: E402
from pbs_monitor.ingest.applier import Applier  # noqa: E402
from pbs_monitor.ingest.collector import clean_pbs_json  # noqa: E402
from pbs_monitor.ingest.store import PgStore, init_schema  # noqa: E402

from tests.test_ingest_postgres import Cluster  # noqa: E402

pytestmark = pytest.mark.skipif(
    shutil.which("initdb") is None or os.environ.get("PBS_INGEST_TEST_SKIP_PG") == "1",
    reason="needs local PostgreSQL binaries")

SAMPLES = Path(__file__).resolve().parent.parent / "pbs_monitor" / "sample_json"


def _load(name, top):
    return json.loads(clean_pbs_json((SAMPLES / name).read_text(errors="ignore")))[top]


@pytest.fixture(scope="module")
def env():
    c = Cluster()
    conn = psycopg2.connect(c.dsn(db="postgres"))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("CREATE DATABASE ingest_test")
        cur.execute("CREATE DATABASE monitor_test")
        cur.execute("CREATE ROLE ingest_svc LOGIN")
    conn.close()
    owner = psycopg2.connect(c.dsn())
    init_schema(owner, service_role="ingest_svc")
    with owner, owner.cursor() as cur:
        cur.execute("INSERT INTO ingest.tokens VALUES ('aaaaaaaaaaaa','polaris',%s,now(),"
                    "now()+interval '1 day',NULL,'')", (b"\0" * 32,))
    yield c
    owner.close()
    c.destroy()


class Feeder:
    def __init__(self, cluster):
        self.store = PgStore(cluster.dsn(user="ingest_svc"), maxconn=2)
        self.seq = 0
        self.epoch = 1

    def push(self, kind, objs, at):
        ts = protocol.format_timestamp(at)
        recs = [{"key": k, "observed_at": ts, "data": v} for k, v in objs.items()]
        body = protocol.build_envelope("polaris", "test-collector", kind, self.epoch, self.seq,
                                       recs, collected_at=at, batch_id=str(uuid.uuid4()))
        res = self.store.commit_batch(protocol.parse_batch(body), protocol.body_sha256(body),
                                      "aaaaaaaaaaaa")
        assert res.outcome == "created"
        self.seq += 1

    def cycle(self, jobs, queues, nodes, server, at):
        self.push("job", jobs, at)
        self.push("queue", queues, at + timedelta(seconds=1))
        self.push("node", nodes, at + timedelta(seconds=2))
        self.push("server", server, at + timedelta(seconds=3))


def _cfg(cluster):
    from pbs_monitor.config import Config
    cfg = Config("/nonexistent")
    cfg.database.url = "postgresql://owner@127.0.0.1:%d/monitor_test" % cluster.port
    cfg.pbs.system = "polaris"
    cfg.database.orphaned_job_threshold_minutes = 180
    return cfg


def test_applier_end_to_end(env):
    from pbs_monitor.database.migrations import DatabaseMigration
    cfg = _cfg(env)
    DatabaseMigration(cfg).create_fresh_database()

    jobs = _load("qstat_f_F_json-output.json", "Jobs")
    queues = _load("qstat_Q_f_F_json-output.json", "Queue")
    nodes = _load("pbsnodes_a_f_json-output.json", "nodes")
    server = _load("qstat_B_f_F_json-output.json", "Server")
    live = {k: v for k, v in jobs.items() if v.get("job_state") != "F"}
    assert len(live) > 10

    feeder = Feeder(env)
    t0 = datetime.now(timezone.utc) - timedelta(minutes=10)
    applier = Applier(lambda: psycopg2.connect(env.dsn()), cfg, "polaris")

    # Incomplete cycle (no trailing server receipt yet) -> nothing applied.
    feeder.push("job", live, t0)
    assert applier.apply_once() is None
    feeder.push("queue", queues, t0 + timedelta(seconds=1))
    feeder.push("node", nodes, t0 + timedelta(seconds=2))
    feeder.push("server", server, t0 + timedelta(seconds=3))

    res = applier.apply_once()
    assert res and res["status"] == "success"
    assert res["jobs_collected"] == len(live)
    assert applier.apply_once() is None  # same snapshot is not re-applied

    db = psycopg2.connect(env.dsn(db="monitor_test"))
    with db.cursor() as cur:
        cur.execute("SELECT count(*), count(*) FILTER (WHERE system='polaris') FROM jobs")
        total, tagged = cur.fetchone()
        assert total == len(live) == tagged
        cur.execute("SELECT count(*) FROM queues")
        assert cur.fetchone()[0] == len(queues)
        cur.execute("SELECT count(*) FROM nodes")
        assert cur.fetchone()[0] == len(nodes)
        cur.execute("SELECT count(*) FROM job_history")
        assert cur.fetchone()[0] >= len(live)

    # Next cycle: one running job disappears from the live set and its history
    # object (qstat -x) now says finished -> applier must record completion.
    gone = next(k for k, v in live.items() if v.get("job_state") == "R")
    finished = dict(live[gone], job_state="F", Exit_status=0)
    live2 = {k: v for k, v in live.items() if k != gone}
    t1 = t0 + timedelta(minutes=5)
    feeder.push("job", dict(live2, **{gone: finished}), t1)
    feeder.push("queue", queues, t1 + timedelta(seconds=1))
    feeder.push("node", nodes, t1 + timedelta(seconds=2))
    feeder.push("server", server, t1 + timedelta(seconds=3))
    res = applier.apply_once()
    assert res["completed_jobs_collected"] == 1
    with db.cursor() as cur:
        cur.execute("SELECT state FROM jobs WHERE job_id=%s", (gone,))
        assert cur.fetchone()[0] in ("FINISHED", "COMPLETED")
    db.close()
