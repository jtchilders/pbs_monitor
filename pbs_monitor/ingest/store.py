"""
PostgreSQL store for batch ingestion (Phase B: synthetic records only).

Uses psycopg2 directly so a receipt and its records commit in ONE transaction
and the HTTP acknowledgment is sent only after ``COMMIT`` has returned with
``synchronous_commit = on``.

Idempotency and ordering rules enforced in the database:

* ``receipts`` primary key ``(system, collector_id, batch_id)``: a batch is
  committed at most once. A concurrent duplicate blocks on the first insert and
  then sees the committed row (``ON CONFLICT DO NOTHING`` + re-read).
* ``receipts`` unique ``(system, collector_id, epoch, sequence)``: a collector
  cannot submit two different batch IDs for the same logical slot.
* ``synthetic_records`` primary key ``(system, record_key)``: a record is only
  replaced by an observation that is strictly newer by
  ``(observed_at, epoch, sequence)``; delayed batches never overwrite newer
  state.
"""

import contextlib
import json
import logging
import threading
from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Dict, Optional

from .auth import TokenRecord
from .protocol import Batch

logger = logging.getLogger(__name__)

SCHEMA = "ingest"

DDL = """
CREATE SCHEMA IF NOT EXISTS ingest;

CREATE TABLE IF NOT EXISTS ingest.tokens (
    token_id      text PRIMARY KEY CHECK (token_id ~ '^[0-9a-f]{12}$'),
    system        text NOT NULL CHECK (system IN ('aurora', 'polaris')),
    token_sha256  bytea NOT NULL CHECK (length(token_sha256) = 32),
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL,
    revoked_at    timestamptz,
    note          text NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS ingest.receipts (
    receipt_id      bigserial UNIQUE,
    system          text NOT NULL,
    collector_id    text NOT NULL,
    batch_id        uuid NOT NULL,
    content_sha256  text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    kind            text NOT NULL,
    epoch           bigint NOT NULL CHECK (epoch >= 0),
    sequence        bigint NOT NULL CHECK (sequence >= 0),
    collected_at    timestamptz NOT NULL,
    complete        boolean NOT NULL,
    record_count    integer NOT NULL,
    applied_count   integer,
    token_id        text NOT NULL REFERENCES ingest.tokens(token_id),
    received_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (system, collector_id, batch_id),
    UNIQUE (system, collector_id, epoch, sequence)
);

CREATE TABLE IF NOT EXISTS ingest.synthetic_records (
    system        text NOT NULL,
    record_key    text NOT NULL,
    observed_at   timestamptz NOT NULL,
    epoch         bigint NOT NULL,
    sequence      bigint NOT NULL,
    collector_id  text NOT NULL,
    batch_id      uuid NOT NULL,
    data          jsonb NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (system, record_key),
    CHECK (record_key LIKE 'syn-' || system || '-%')
);
-- Latest observed raw PBS object (qstat/pbsnodes JSON) per (system, kind, key).
CREATE TABLE IF NOT EXISTS ingest.pbs_objects (
    system        text NOT NULL,
    kind          text NOT NULL CHECK (kind IN ('job','queue','node','reservation','server')),
    object_key    text NOT NULL,
    observed_at   timestamptz NOT NULL,
    epoch         bigint NOT NULL,
    sequence      bigint NOT NULL,
    collector_id  text NOT NULL,
    batch_id      uuid NOT NULL,
    data          jsonb NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (system, kind, object_key)
);
CREATE INDEX IF NOT EXISTS pbs_objects_updated ON ingest.pbs_objects (system, kind, updated_at);
"""

# Least-privilege grants for the service role (placeholder %(role)s is an
# identifier validated by the caller, never user input).
GRANTS = """
GRANT USAGE ON SCHEMA ingest TO {role};
GRANT SELECT (token_id, system, token_sha256, expires_at, revoked_at)
    ON ingest.tokens TO {role};
GRANT SELECT, INSERT ON ingest.receipts TO {role};
GRANT UPDATE (applied_count) ON ingest.receipts TO {role};
GRANT USAGE ON SEQUENCE ingest.receipts_receipt_id_seq TO {role};
GRANT SELECT, INSERT, UPDATE ON ingest.synthetic_records TO {role};
GRANT SELECT, INSERT, UPDATE ON ingest.pbs_objects TO {role};
"""

_RECEIPT_COLS = ("receipt_id, system, collector_id, batch_id::text, content_sha256, "
                 "epoch, sequence, record_count, applied_count, received_at")


class StoreUnavailable(RuntimeError):
    """The database could not be reached or the outcome is unknown."""


@dataclass(frozen=True)
class CommitResult:
    outcome: str          # created | replayed | conflict | sequence_reused
    receipt: Optional[Dict]


def _receipt_dict(row) -> Dict:
    return {
        "receipt_id": row[0], "system": row[1], "collector_id": row[2],
        "batch_id": row[3], "content_sha256": row[4], "epoch": row[5],
        "sequence": row[6], "record_count": row[7], "applied_count": row[8],
        "received_at": row[9].isoformat().replace("+00:00", "Z"),
    }


class PgStore:
    """Thread-safe store over a small psycopg2 connection pool."""

    def __init__(self, dsn: str = "", minconn: int = 1, maxconn: int = 8,
                 connect_timeout: int = 5,
                 fault: Optional[Callable[[str], None]] = None):
        import psycopg2
        import psycopg2.extras
        import psycopg2.pool
        self._pg = psycopg2
        self._extras = psycopg2.extras
        self._dsn = dsn
        self._minconn = minconn
        self._maxconn = maxconn
        self._connect_timeout = connect_timeout
        self._pool = None
        self._lock = threading.Lock()
        self._fault = fault

    # -- connection management ------------------------------------------------
    def _get_pool(self):
        with self._lock:
            if self._pool is None:
                self._pool = self._pg.pool.ThreadedConnectionPool(
                    0, self._maxconn, self._dsn,
                    connect_timeout=self._connect_timeout,
                    options="-c synchronous_commit=on -c statement_timeout=30000")
            return self._pool

    @contextlib.contextmanager
    def _conn(self):
        pg = self._pg
        try:
            pool = self._get_pool()
            conn = pool.getconn()
        except (pg.OperationalError, pg.InterfaceError, pg.pool.PoolError) as exc:
            raise StoreUnavailable("connect failed: %s" % type(exc).__name__)
        broken = False
        try:
            yield conn
        except (pg.OperationalError, pg.InterfaceError) as exc:
            broken = True
            raise StoreUnavailable("database error: %s" % type(exc).__name__)
        except BaseException:
            broken = conn.closed != 0
            raise
        finally:
            if conn.closed:
                broken = True
            if not broken:
                try:
                    if conn.get_transaction_status() != 0:  # not idle
                        conn.rollback()
                except Exception:
                    broken = True
            try:
                pool.putconn(conn, close=broken)
            except Exception:
                pass

    def close(self):
        with self._lock:
            if self._pool is not None:
                self._pool.closeall()
                self._pool = None

    # -- operations -------------------------------------------------------------
    def ping(self) -> bool:
        with self._conn() as conn:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT 1")
                return cur.fetchone()[0] == 1

    def lookup_token(self, token_id: str) -> Optional[TokenRecord]:
        with self._conn() as conn:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT token_id, system, token_sha256, expires_at, revoked_at "
                    "FROM ingest.tokens WHERE token_id = %s", (token_id,))
                row = cur.fetchone()
        if row is None:
            return None
        return TokenRecord(token_id=row[0], system=row[1],
                           token_sha256=bytes(row[2]), expires_at=row[3],
                           revoked_at=row[4])

    def commit_batch(self, batch: Batch, digest: str, token_id: str) -> CommitResult:
        key = (batch.system, batch.collector_id, batch.batch_id)
        with self._conn() as conn:
            with conn:  # commits on normal exit, rolls back on exception
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO ingest.receipts (system, collector_id, batch_id, "
                        "content_sha256, kind, epoch, sequence, collected_at, complete, "
                        "record_count, token_id) VALUES "
                        "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                        "ON CONFLICT DO NOTHING RETURNING " + _RECEIPT_COLS,
                        key + (digest, batch.kind, batch.epoch, batch.sequence,
                               batch.collected_at, batch.complete,
                               len(batch.records), token_id))
                    row = cur.fetchone()
                    if row is None:
                        cur.execute("SELECT " + _RECEIPT_COLS + " FROM ingest.receipts "
                                    "WHERE system=%s AND collector_id=%s AND batch_id=%s",
                                    key)
                        existing = cur.fetchone()
                        if existing is None:
                            return CommitResult("sequence_reused", None)
                        receipt = _receipt_dict(existing)
                        if receipt["content_sha256"] == digest:
                            return CommitResult("replayed", receipt)
                        return CommitResult("conflict", {"batch_id": batch.batch_id})
                    receipt_id = row[0]
                    applied = 0
                    if batch.records and batch.kind != "synthetic":
                        rows = [(batch.system, batch.kind, r.key, r.observed_at, batch.epoch,
                                 batch.sequence, batch.collector_id, batch.batch_id,
                                 json.dumps(r.data, sort_keys=True, ensure_ascii=False))
                                for r in batch.records]
                        returned = self._extras.execute_values(
                            cur,
                            "INSERT INTO ingest.pbs_objects AS t (system, kind, object_key, "
                            "observed_at, epoch, sequence, collector_id, batch_id, data) "
                            "VALUES %s ON CONFLICT (system, kind, object_key) DO UPDATE SET "
                            "observed_at=EXCLUDED.observed_at, epoch=EXCLUDED.epoch, "
                            "sequence=EXCLUDED.sequence, collector_id=EXCLUDED.collector_id, "
                            "batch_id=EXCLUDED.batch_id, data=EXCLUDED.data, "
                            "updated_at=clock_timestamp() "
                            "WHERE (t.observed_at, t.epoch, t.sequence) < "
                            "(EXCLUDED.observed_at, EXCLUDED.epoch, EXCLUDED.sequence) "
                            "RETURNING 1",
                            rows, template="(%s, %s, %s, %s, %s, %s, %s, %s::uuid, %s::jsonb)",
                            page_size=1000, fetch=True)
                        applied = len(returned)
                    elif batch.records:
                        rows = [(batch.system, r.key, r.observed_at, batch.epoch,
                                 batch.sequence, batch.collector_id, batch.batch_id,
                                 json.dumps(r.data, sort_keys=True, ensure_ascii=False))
                                for r in batch.records]
                        returned = self._extras.execute_values(
                            cur,
                            "INSERT INTO ingest.synthetic_records AS t (system, record_key, "
                            "observed_at, epoch, sequence, collector_id, batch_id, data) "
                            "VALUES %s ON CONFLICT (system, record_key) DO UPDATE SET "
                            "observed_at=EXCLUDED.observed_at, epoch=EXCLUDED.epoch, "
                            "sequence=EXCLUDED.sequence, collector_id=EXCLUDED.collector_id, "
                            "batch_id=EXCLUDED.batch_id, data=EXCLUDED.data, "
                            "updated_at=clock_timestamp() "
                            "WHERE (t.observed_at, t.epoch, t.sequence) < "
                            "(EXCLUDED.observed_at, EXCLUDED.epoch, EXCLUDED.sequence) "
                            "RETURNING 1",
                            rows, template="(%s, %s, %s, %s, %s, %s, %s::uuid, %s::jsonb)",
                            page_size=1000, fetch=True)
                        applied = len(returned)
                    if self._fault:
                        self._fault("before_commit")
                    cur.execute("UPDATE ingest.receipts SET applied_count=%s "
                                "WHERE receipt_id=%s RETURNING " + _RECEIPT_COLS,
                                (applied, receipt_id))
                    receipt = _receipt_dict(cur.fetchone())
            # COMMIT has returned here; only now is the batch acknowledged.
        if self._fault:
            self._fault("after_commit")
        return CommitResult("created", receipt)


def init_schema(conn, service_role: Optional[str] = None) -> None:
    """Create the ingest schema and optionally grant the service role.

    ``conn`` must belong to the schema owner. ``service_role`` must be a plain
    lowercase identifier.
    """
    import re
    with conn, conn.cursor() as cur:
        cur.execute(DDL)
        if service_role:
            if not re.match(r"^[a-z_][a-z0-9_]{0,62}$", service_role):
                raise ValueError("invalid role name")
            cur.execute(GRANTS.format(role=service_role))


def insert_token(conn, token_id: str, system: str, sha256: bytes,
                 expires_at: datetime, note: str = "") -> None:
    with conn, conn.cursor() as cur:
        cur.execute("INSERT INTO ingest.tokens (token_id, system, token_sha256, "
                    "expires_at, note) VALUES (%s, %s, %s, %s, %s)",
                    (token_id, system, sha256, expires_at, note))
