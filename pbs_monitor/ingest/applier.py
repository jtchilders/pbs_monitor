"""Hermes-side applier: raw ingested PBS objects -> production pbs-monitor tables.

The collector on a login node ships raw ``qstat``/``pbsnodes`` JSON objects into
``ingest.pbs_objects`` (latest object per ``(system, kind, key)``).  This module
replays the newest *complete* snapshot through the unmodified production
``DataCollector.collect_and_persist()`` by substituting a ``PBSCommands`` whose
``_run_command`` returns JSON rebuilt from the raw store instead of executing
PBS binaries.  All conversion, job-history, orphan and snapshot logic is
therefore the same code path the login-node daemon uses.

Completeness rule (no protocol change needed): every collector cycle enqueues
the ``job`` section first and ``server`` last, and the uploader drains strictly
in sequence order.  A job snapshot observed at ``L`` is therefore complete once
a ``server`` receipt for the same system has ``collected_at > L``.

Time zone: PBS reports times as naive local-time strings (``"Mon Dec 14 14:53:10
2026"``) and the production code parses them naively, relying on the process and
the PostgreSQL session sharing the cluster's local zone (true on login nodes).  The
applier therefore pins ``TZ`` and ``PGTZ`` to the source cluster's zone
(``--timezone``, default ``America/Chicago``) before anything opens a connection.

History: jobs that start and finish between two snapshots never appear as live,
so the snapshot path never asks for their history.  The login-node daemon covers
them with ``HistoryReconciler``; the applier runs the same reconciler against the
raw history objects, incrementally by ``updated_at`` with a safety overlap.

Reservations: ``pbs_rstat`` has no JSON mode, so the collector parses
``pbs_rstat -f`` into one attribute dict per reservation and ships the full set
every cycle (possibly empty).  The applier treats the newest reservation batch
as authoritative, so a reservation absent from it is gone from PBS.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import time
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional

from ..pbs_commands import PBSCommands

log = logging.getLogger("pbs_ingest.applier")

# kind -> top-level key PBS uses in its JSON output
_TOP = {"job": "Jobs", "queue": "Queue", "node": "nodes", "server": "Server"}


class RawSnapshot:
    """One consistent view of the raw store for a single apply cycle."""

    def __init__(self, conn, system: str):
        self.conn = conn
        self.system = system
        self.job_ts: Optional[datetime] = None
        # When set, an unfiltered history() returns only objects updated after it.
        self.history_since: Optional[datetime] = None
        self._cache: Dict[str, Dict[str, Any]] = {}

    def _q(self, sql: str, args) -> List[tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()

    def ready_job_snapshot(self) -> Optional[datetime]:
        """Timestamp of the newest job snapshot if it is complete, else None."""
        row = self._q("SELECT max(observed_at) FROM ingest.pbs_objects "
                      "WHERE system=%s AND kind='job'", (self.system,))[0]
        latest = row[0]
        if latest is None:
            return None
        done = self._q("SELECT 1 FROM ingest.receipts WHERE system=%s AND kind='server' "
                       "AND collected_at > %s LIMIT 1", (self.system, latest))
        return latest if done else None

    def latest(self, kind: str) -> Dict[str, Any]:
        if kind not in self._cache:
            if kind == "job":
                rows = self._q("SELECT object_key, data FROM ingest.pbs_objects "
                               "WHERE system=%s AND kind='job' AND observed_at=%s "
                               "AND coalesce(data->>'job_state','') <> 'F'",
                               (self.system, self.job_ts))
            else:
                rows = self._q("SELECT object_key, data FROM ingest.pbs_objects o "
                               "WHERE system=%s AND kind=%s AND observed_at = "
                               "(SELECT max(observed_at) FROM ingest.pbs_objects "
                               " WHERE system=%s AND kind=%s)",
                               (self.system, kind, self.system, kind))
            self._cache[kind] = {k: d for k, d in rows}
        return self._cache[kind]

    def reservations(self) -> Dict[str, Any]:
        """Reservations in the newest reservation batch (empty batch -> none).

        Keyed off the receipt, not ``max(observed_at)`` of the objects: an empty
        batch writes no objects, and the previous set must not linger.
        """
        if "reservation" not in self._cache:
            rows = self._q("SELECT o.object_key, o.data FROM ingest.pbs_objects o "
                           "WHERE o.system=%s AND o.kind='reservation' AND o.observed_at = "
                           "(SELECT max(collected_at) FROM ingest.receipts "
                           " WHERE system=%s AND kind='reservation')",
                           (self.system, self.system))
            self._cache["reservation"] = {k: d for k, d in rows}
        return self._cache["reservation"]

    def history(self, job_ids: Optional[List[str]]) -> Dict[str, Any]:
        """``qstat -x`` equivalent: last known object for the given (or all) jobs."""
        if job_ids:
            rows = self._q("SELECT object_key, data FROM ingest.pbs_objects "
                           "WHERE system=%s AND kind='job' AND object_key = ANY(%s)",
                           (self.system, list(job_ids)))
        elif self.history_since is not None:
            rows = self._q("SELECT object_key, data FROM ingest.pbs_objects "
                           "WHERE system=%s AND kind='job' AND updated_at > %s",
                           (self.system, self.history_since))
        else:
            rows = self._q("SELECT object_key, data FROM ingest.pbs_objects "
                           "WHERE system=%s AND kind='job'", (self.system,))
        return {k: d for k, d in rows}

    def max_job_updated_at(self) -> Optional[datetime]:
        return self._q("SELECT max(updated_at) FROM ingest.pbs_objects "
                       "WHERE system=%s AND kind='job'", (self.system,))[0][0]


class RawPBSCommands(PBSCommands):
    """PBSCommands whose command output comes from a RawSnapshot."""

    def __init__(self, snapshot_provider: Callable[[], RawSnapshot], timeout: int = 30):
        super().__init__(timeout=timeout, use_sample_data=False)
        self._snap = snapshot_provider

    def pbs_rstat_all_detailed(self):
        """All reservations from one ``pbs_rstat -f`` rendering (no summary pass).

        The summary/short-id path exists for live PBS; here the full IDs are
        already known, so parse each block directly.
        """
        from ..models.reservation import PBSReservation
        text = self._run_command(["pbs_rstat", "-f"])
        out = []
        for block in text.split("\n\nResv ID: "):
            block = block if block.startswith("Resv ID: ") else "Resv ID: " + block
            if block.strip() == "Resv ID:":
                continue
            try:
                out.append(PBSReservation.from_detailed_output(block))
            except Exception as exc:  # one malformed record must not drop the rest
                log.warning("skipping unparsable reservation: %s", exc)
        return out

    def _run_command(self, command: List[str], timeout: Optional[int] = None) -> str:
        exe = os.path.basename(command[0])
        args = command[1:]
        snap = self._snap()
        if exe == "qstat":
            if "--version" in args:
                return "pbs_version = raw-ingest"
            flags = [a for a in args if a.startswith("-")]
            ids = [a for a in args if not a.startswith("-") and a not in ("json",)]
            if "-x" in flags:
                return json.dumps({"Jobs": snap.history(ids or None)})
            if "-Q" in flags or "-Qf" in flags:
                return json.dumps({"Queue": snap.latest("queue")})
            if "-B" in flags or "-Bf" in flags:
                return json.dumps({"Server": snap.latest("server")})
            jobs = snap.latest("job")
            if ids:
                jobs = {k: v for k, v in jobs.items() if k in ids}
            return json.dumps({"Jobs": jobs})
        if exe == "pbsnodes":
            nodes = snap.latest("node")
            names = [a for a in args if not a.startswith("-") and a != "json"]
            if names:
                nodes = {k: v for k, v in nodes.items() if k in names}
            return json.dumps({"nodes": nodes})
        if exe == "pbs_rstat":
            # Re-render the shipped attribute dicts as ``pbs_rstat -f`` text so
            # the production parser (PBSReservation.from_detailed_output) is reused.
            resv = self._snap().reservations()
            ids = [a for a in args if not a.startswith("-")]
            if "-f" in args:
                return "\n\n".join(
                    "Resv ID: %s\n%s" % (rid, "\n".join("%s = %s" % kv for kv in attrs.items()))
                    for rid, attrs in resv.items() if not ids or rid in ids)
            raise RuntimeError("RawPBSCommands: only pbs_rstat -f is supported")
        raise RuntimeError("RawPBSCommands: unsupported command %s" % exe)


def pin_timezone(tz: str) -> None:
    """Make naive datetimes mean cluster-local time in Python and in PostgreSQL."""
    os.environ["TZ"] = tz
    os.environ["PGTZ"] = tz  # libpq sends this as the session TimeZone
    if hasattr(time, "tzset"):  # absent on some non-glibc builds; PGTZ is what stores times
        time.tzset()


class Applier:
    # Overlap re-scanned on each incremental reconcile: covers ingest commits whose
    # updated_at (clock_timestamp at write) is earlier than an already-seen max.
    RECONCILE_OVERLAP = timedelta(minutes=15)

    def __init__(self, source_connect: Callable[[], Any], config, system: str,
                 timezone: Optional[str] = None,
                 reconcile_interval: float = 300.0):
        if timezone:
            pin_timezone(timezone)
        from ..data_collector import DataCollector
        self.source_connect = source_connect
        self.system = system
        self.reconcile_interval = reconcile_interval
        self._reconcile_watermark: Optional[datetime] = None  # None -> full scan
        self._last_reconcile_mono: Optional[float] = None
        self.collector = DataCollector(config, enable_database=True)
        self._snapshot: Optional[RawSnapshot] = None
        self.collector.pbs_commands = RawPBSCommands(lambda: self._snapshot,
                                                     timeout=config.pbs.command_timeout)
        self.last_applied: Optional[datetime] = None

    def apply_once(self) -> Optional[Dict[str, Any]]:
        conn = self.source_connect()
        try:
            conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
            snap = RawSnapshot(conn, self.system)
            ready = snap.ready_job_snapshot()
            if ready is None or ready == self.last_applied:
                conn.rollback()
                return None
            snap.job_ts = ready
            self._snapshot = snap
            # Force a fresh server read for this cycle (scoring formula/defaults).
            self.collector._last_server_update = None
            result = self.collector.collect_and_persist("hermes-applier")
            self.last_applied = ready
            result["snapshot_at"] = ready.isoformat()
            rec = self._maybe_reconcile(snap)
            if rec is not None:
                result["reconciliation"] = rec
            conn.rollback()
            return result
        finally:
            self._snapshot = None
            conn.close()


    def _maybe_reconcile(self, snap: RawSnapshot) -> Optional[Dict[str, Any]]:
        now = time.monotonic()
        if (self._last_reconcile_mono is not None
                and now - self._last_reconcile_mono < self.reconcile_interval):
            return None
        self._last_reconcile_mono = now
        high = snap.max_job_updated_at()
        if self._reconcile_watermark is not None:
            snap.history_since = self._reconcile_watermark - self.RECONCILE_OVERLAP
        try:
            res = self.collector._run_reconciliation()
        except Exception:
            log.exception("history reconciliation failed")
            return {"status": "failed"}
        finally:
            snap.history_since = None
        if res is None:
            return None
        if res.status == "success" and high is not None:
            self._reconcile_watermark = high
        return {"status": res.status, "observed": res.observed,
                "inserted": res.inserted, "repaired": res.repaired}


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description="Apply raw ingested PBS objects to pbs-monitor tables")
    p.add_argument("--system", required=True, choices=["aurora", "polaris"])
    p.add_argument("--source-dsn", default=os.environ.get("PBS_INGEST_SOURCE_DSN", ""),
                   help="libpq DSN of the raw ingest DB (default: PG* env vars)")
    p.add_argument("--target-url", default=os.environ.get("PBS_MONITOR_DB_URL"),
                   help="SQLAlchemy URL of the production DB")
    p.add_argument("--config", default=None, help="pbs-monitor YAML config")
    p.add_argument("--poll", type=int, default=60, help="seconds between checks")
    p.add_argument("--orphan-threshold-minutes", type=int, default=180,
                   help="raw history arrives hourly; keep above that cadence")
    p.add_argument("--timezone", default="America/Chicago",
                   help="IANA zone PBS on the source cluster reports times in")
    p.add_argument("--reconcile-interval", type=float, default=300.0,
                   help="seconds between history reconciliation passes")
    p.add_argument("--init-db", action="store_true", help="create schema if missing, then continue")
    p.add_argument("--once", action="store_true")
    a = p.parse_args(argv)
    pin_timezone(a.timezone)  # before any DB connection is opened
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if not a.target_url:
        p.error("--target-url or PBS_MONITOR_DB_URL is required")

    import psycopg2
    from ..config import Config
    cfg = Config(a.config) if a.config else Config("/nonexistent")
    cfg.database.url = a.target_url
    cfg.pbs.system = a.system
    cfg.database.orphaned_job_threshold_minutes = a.orphan_threshold_minutes

    if a.init_db:
        from ..database.migrations import DatabaseMigration
        mig = DatabaseMigration(cfg)
        mig.db_manager.initialize()
        from sqlalchemy import inspect
        if "jobs" in inspect(mig.db_manager.engine).get_table_names():
            mig.migrate_to_latest()
        else:
            mig.create_fresh_database()

    applier = Applier(lambda: psycopg2.connect(a.source_dsn), cfg, a.system,
                      timezone=a.timezone, reconcile_interval=a.reconcile_interval)
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    while not stop["flag"]:
        try:
            res = applier.apply_once()
            if res:
                log.info("applied snapshot %s: %s", res.get("snapshot_at"),
                         {k: res[k] for k in ("jobs_collected", "completed_jobs_collected",
                                              "queues_collected", "nodes_collected",
                                              "duration_seconds", "reconciliation")
                                         if k in res})
        except Exception:
            log.exception("apply cycle failed")
        if a.once:
            break
        for _ in range(a.poll):
            if stop["flag"]:
                break
            time.sleep(1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
