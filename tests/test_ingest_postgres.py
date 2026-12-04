"""
PostgreSQL integration tests for batch ingestion (Phase B).

Starts a THROWAWAY PostgreSQL cluster in a temp directory (skipped if
``initdb`` is not on PATH, or set PBS_INGEST_TEST_SKIP_PG=1). Exercises the
real FastAPI app + PgStore over a least-privilege service role, including the
failure experiments from the migration plan.
"""

import concurrent.futures
import gzip
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest

psycopg2 = pytest.importorskip("psycopg2")
from fastapi.testclient import TestClient  # noqa: E402

from pbs_monitor.ingest import auth, protocol  # noqa: E402
from pbs_monitor.ingest.service import create_app  # noqa: E402
from pbs_monitor.ingest.store import PgStore, init_schema, insert_token  # noqa: E402

pytestmark = pytest.mark.skipif(
    shutil.which("initdb") is None or os.environ.get("PBS_INGEST_TEST_SKIP_PG") == "1",
    reason="needs local PostgreSQL binaries")

URL = "/api/ingest/v1/batches"


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Cluster:
    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="pbsingest-pg-")
        self.data = os.path.join(self.dir, "data")
        self.port = _free_port()
        self.env = dict(os.environ, LC_ALL="C", LANG="C")
        subprocess.run(["initdb", "-D", self.data, "-U", "owner", "-A", "trust",
                        "--no-locale", "-E", "UTF8"], check=True, env=self.env,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.start()

    def start(self):
        subprocess.run(["pg_ctl", "-D", self.data, "-w", "-l",
                        os.path.join(self.dir, "log"), "-o",
                        "-p %d -k %s -c listen_addresses=127.0.0.1" % (self.port, self.dir),
                        "start"], check=True, env=self.env, stdout=subprocess.DEVNULL)

    def stop(self):
        subprocess.run(["pg_ctl", "-D", self.data, "-w", "-m", "fast", "stop"],
                       check=True, env=self.env, stdout=subprocess.DEVNULL)

    def dsn(self, user="owner", db="ingest_test"):
        return "host=127.0.0.1 port=%d user=%s dbname=%s" % (self.port, user, db)

    def destroy(self):
        try:
            self.stop()
        finally:
            shutil.rmtree(self.dir, ignore_errors=True)


@pytest.fixture(scope="module")
def cluster():
    c = Cluster()
    conn = psycopg2.connect(c.dsn(db="postgres"))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("CREATE DATABASE ingest_test")
        cur.execute("CREATE ROLE ingest_svc LOGIN")
    conn.close()
    yield c
    c.destroy()


@pytest.fixture
def db(cluster):
    """Fresh schema + two tokens per test. Yields (cluster, owner_conn, tokens)."""
    conn = psycopg2.connect(cluster.dsn())
    with conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS ingest CASCADE")
    init_schema(conn, service_role="ingest_svc")
    tokens = {}
    for system in ("aurora", "polaris"):
        tid, token, h = auth.generate_token()
        insert_token(conn, tid, system, h, datetime.now(timezone.utc) + timedelta(days=180))
        tokens[system] = token
    yield cluster, conn, tokens
    conn.close()


def make_client(cluster, fault=None):
    store = PgStore(cluster.dsn(user="ingest_svc"), maxconn=16, fault=fault)
    return TestClient(create_app(store)), store


def post(tc, token, body, gz=False, digest=None):
    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json",
               protocol.DIGEST_HEADER: digest or protocol.body_sha256(body)}
    data = body
    if gz:
        data = gzip.compress(body)
        headers["Content-Encoding"] = "gzip"
    return tc.post(URL, content=data, headers=headers)


def batch(system="aurora", seq=1, epoch=0, records=None, observed=None, bid=None):
    observed = observed or datetime(2026, 12, 4, 12, tzinfo=timezone.utc)
    if records is None:
        records = [{"key": "syn-%s-%d" % (system, i),
                    "observed_at": protocol.format_timestamp(observed),
                    "data": {"i": i, "seq": seq}} for i in range(3)]
    return protocol.build_envelope(system, "collector-1", "synthetic", epoch, seq, records,
                                   batch_id=bid, collected_at=observed)


def q(conn, sql, args=()):
    with conn, conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def counts(conn):
    return (q(conn, "SELECT count(*) FROM ingest.receipts")[0][0],
            q(conn, "SELECT count(*) FROM ingest.synthetic_records")[0][0])


# ---------------------------------------------------------------- happy path + idempotency

def test_create_then_replay_returns_same_receipt(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    body = batch()
    r1 = post(tc, tok["aurora"], body, gz=True)
    assert r1.status_code == 201, r1.text
    r2 = post(tc, tok["aurora"], body)
    assert r2.status_code == 200 and r2.json()["outcome"] == "replayed"
    a, b = r1.json(), r2.json()
    for k in ("receipt_id", "batch_id", "content_sha256", "received_at", "applied_count"):
        assert a[k] == b[k]
    assert a["applied_count"] == 3
    assert counts(conn) == (1, 3)
    rows = q(conn, "SELECT system, record_key, data->>'seq' FROM ingest.synthetic_records "
                   "ORDER BY record_key")
    assert rows == [("aurora", "syn-aurora-%d" % i, "1") for i in range(3)]
    store.close()


def test_same_batch_id_different_content_conflicts(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    bid = str(uuid.uuid4())
    assert post(tc, tok["aurora"], batch(bid=bid)).status_code == 201
    other = batch(bid=bid, records=[{"key": "syn-aurora-x", "observed_at":
                                     "2026-12-04T12:00:00Z", "data": {"changed": True}}])
    r = post(tc, tok["aurora"], other)
    assert r.status_code == 409 and r.json()["error"] == "batch_id_conflict"
    assert counts(conn) == (1, 3)
    store.close()


def test_reused_sequence_with_new_batch_id_conflicts(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    assert post(tc, tok["aurora"], batch(seq=7)).status_code == 201
    r = post(tc, tok["aurora"], batch(seq=7))
    assert r.status_code == 409 and r.json()["error"] == "sequence_reused"
    assert counts(conn) == (1, 3)
    store.close()


def test_delayed_batch_does_not_overwrite_newer_state(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    t0 = datetime(2026, 12, 4, 12, tzinfo=timezone.utc)
    newer = batch(seq=2, observed=t0 + timedelta(minutes=5))
    older = batch(seq=1, observed=t0)
    assert post(tc, tok["aurora"], newer).json()["applied_count"] == 3
    r = post(tc, tok["aurora"], older)
    assert r.status_code == 201 and r.json()["applied_count"] == 0
    assert {x[0] for x in q(conn, "SELECT data->>'seq' FROM ingest.synthetic_records")} == {"2"}
    store.close()


# ---------------------------------------------------------------- authentication / authorization

def test_auth_failures_write_nothing(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    body = batch()
    no = tc.post(URL, content=body, headers={"Content-Type": "application/json",
                                              protocol.DIGEST_HEADER: protocol.body_sha256(body)})
    assert no.status_code == 401 and no.json()["error"] == "missing_credential"
    assert post(tc, auth.generate_token()[1], body).status_code == 401
    assert post(tc, tok["aurora"][:-2] + "zz", body).status_code == 401
    cross = post(tc, tok["polaris"], body)
    assert cross.status_code == 403 and cross.json()["error"] == "system_not_authorized"
    assert counts(conn) == (0, 0)
    for r in (no, cross):
        assert tok["aurora"] not in r.text and tok["polaris"] not in r.text
    store.close()


def test_expiry_revocation_and_rotation_overlap(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    tid2, tok2, h2 = auth.generate_token()
    insert_token(conn, tid2, "aurora", h2, datetime.now(timezone.utc) + timedelta(days=1))
    assert post(tc, tok["aurora"], batch(seq=1)).status_code == 201
    assert post(tc, tok2, batch(seq=2)).status_code == 201        # overlap: both valid
    q(conn, "UPDATE ingest.tokens SET revoked_at=now() WHERE token_id=%s RETURNING 1",
      (auth.parse_token(tok["aurora"]),))
    r = post(tc, tok["aurora"], batch(seq=3))
    assert r.status_code == 401 and r.json()["error"] == "credential_revoked"
    q(conn, "UPDATE ingest.tokens SET expires_at=now() - interval '1 s' "
            "WHERE token_id=%s RETURNING 1", (tid2,))
    r = post(tc, tok2, batch(seq=3))
    assert r.status_code == 401 and r.json()["error"] == "credential_expired"
    assert counts(conn) == (2, 3)
    store.close()


# ---------------------------------------------------------------- request validation

def test_header_and_body_validation(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    body = batch()
    assert post(tc, tok["aurora"], body, digest="0" * 64).json()["error"] == "digest_mismatch"
    h = {"Authorization": "Bearer " + tok["aurora"], protocol.DIGEST_HEADER:
         protocol.body_sha256(body)}
    assert tc.post(URL, content=body, headers=dict(h, **{"Content-Type": "text/plain"})
                   ).status_code == 415
    assert tc.post(URL, content=body, headers=dict(h, **{"Content-Type": "application/json",
                                                         "Content-Encoding": "br"})
                   ).status_code == 415
    assert tc.post(URL, content=b"not gzip", headers=dict(
        h, **{"Content-Type": "application/json", "Content-Encoding": "gzip"})
    ).json()["error"] == "invalid_gzip"
    assert tc.post(URL, content=body, headers={"Authorization": h["Authorization"],
                                               "Content-Type": "application/json"}
                   ).json()["error"] == "missing_digest"
    bomb = gzip.compress(b" " * (protocol.MAX_BODY_BYTES + 10))
    assert tc.post(URL, content=bomb, headers=dict(
        h, **{"Content-Type": "application/json", "Content-Encoding": "gzip"})
    ).status_code == 413
    bad = body.replace(b'"protocol":"pbs-ingest/1"', b'"protocol":"pbs-ingest/9"')
    r = post(tc, tok["aurora"], bad)
    assert r.status_code == 422 and r.json()["error"] == "unsupported_protocol"
    assert counts(conn) == (0, 0)
    store.close()


# ---------------------------------------------------------------- failure experiments

def test_commit_then_response_lost_then_retry(db):
    cluster, conn, tok = db
    fired = []

    def fault(stage):
        if stage == "after_commit" and not fired:
            fired.append(stage)
            raise RuntimeError("simulated crash after COMMIT, before response")

    tc, store = make_client(cluster, fault)
    body = batch()
    r1 = post(tc, tok["aurora"], body)
    assert r1.status_code == 503            # client never saw a success
    assert counts(conn) == (1, 3)           # but the data is durable
    r2 = post(tc, tok["aurora"], body)
    assert r2.status_code == 200 and r2.json()["outcome"] == "replayed"
    assert counts(conn) == (1, 3)
    store.close()


def test_failure_before_commit_rolls_back_everything(db):
    cluster, conn, tok = db

    def fault(stage):
        if stage == "before_commit":
            raise RuntimeError("simulated crash before COMMIT")

    tc, store = make_client(cluster, fault)
    assert post(tc, tok["aurora"], batch()).status_code == 503
    assert counts(conn) == (0, 0)
    store.close()
    tc2, store2 = make_client(cluster)
    assert post(tc2, tok["aurora"], batch()).status_code == 201
    store2.close()


def test_concurrent_duplicates_commit_exactly_once(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    body = batch(records=[{"key": "syn-aurora-%d" % i, "observed_at": "2026-12-04T12:00:00Z",
                           "data": {"i": i}} for i in range(2000)])
    barrier = threading.Barrier(12)

    def go(_):
        barrier.wait()
        r = post(tc, tok["aurora"], body)
        return r.status_code, r.json().get("receipt_id")

    with concurrent.futures.ThreadPoolExecutor(12) as ex:
        results = list(ex.map(go, range(12)))
    statuses = sorted(s for s, _ in results)
    assert statuses.count(201) == 1 and statuses.count(200) == 11, statuses
    assert len({rid for _, rid in results}) == 1
    assert counts(conn) == (1, 2000)
    store.close()


def test_database_outage_returns_503_then_recovers(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    assert post(tc, tok["aurora"], batch(seq=1)).status_code == 201
    conn.close()
    cluster.stop()
    try:
        r = post(tc, tok["aurora"], batch(seq=2))
        assert r.status_code == 503 and r.headers.get("Retry-After") == "5"
    finally:
        cluster.start()
    body = batch(seq=2)
    for _ in range(3):  # pooled connections from before the outage are discarded
        r = post(tc, tok["aurora"], body)
        if r.status_code != 503:
            break
    assert r.status_code == 201, r.text
    c2 = psycopg2.connect(cluster.dsn())
    assert counts(c2) == (2, 3)
    c2.close()
    store.close()


def test_service_restart_preserves_receipts(db):
    cluster, conn, tok = db
    tc, store = make_client(cluster)
    body = batch()
    first = post(tc, tok["aurora"], body).json()
    store.close()
    tc2, store2 = make_client(cluster)       # new process-equivalent
    again = post(tc2, tok["aurora"], body)
    assert again.status_code == 200 and again.json()["receipt_id"] == first["receipt_id"]
    store2.close()


# ---------------------------------------------------------------- least privilege

def test_service_role_is_least_privilege(db):
    cluster, conn, tok = db
    svc = psycopg2.connect(cluster.dsn(user="ingest_svc"))
    forbidden = [
        "DELETE FROM ingest.receipts",
        "DELETE FROM ingest.synthetic_records",
        "UPDATE ingest.receipts SET content_sha256 = repeat('0', 64)",
        "INSERT INTO ingest.tokens (token_id, system, token_sha256, expires_at) "
        "VALUES ('aaaaaaaaaaaa', 'aurora', decode(repeat('00', 32), 'hex'), now())",
        "UPDATE ingest.tokens SET revoked_at = NULL",
        "SELECT note FROM ingest.tokens",
        "TRUNCATE ingest.receipts",
        "CREATE TABLE ingest.x (i int)",
    ]
    for sql in forbidden:
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            with svc, svc.cursor() as cur:
                cur.execute(sql)
    svc.close()


def test_database_enforces_record_system_prefix(db):
    cluster, conn, tok = db
    with pytest.raises(psycopg2.errors.CheckViolation):
        q(conn, "INSERT INTO ingest.synthetic_records (system, record_key, observed_at, "
                "epoch, sequence, collector_id, batch_id, data) VALUES ('aurora', "
                "'syn-polaris-1', now(), 0, 0, 'c', gen_random_uuid(), '{}') RETURNING 1")
