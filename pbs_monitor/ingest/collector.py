"""
Parallel PBS collector that pushes raw PBS JSON to the Hermes ingest API.

Standard library only. It runs NEXT TO the production daemon and never touches
the local PostgreSQL database: each cycle it snapshots PBS (jobs, queues,
nodes, server; job history every N cycles), splits the records into
``pbs-ingest/1`` batches, durably spools them, and drains the spool over HTTPS.

usage::

    python -m pbs_monitor.ingest.collector --system polaris \\
        --base-url https://pbs-monitor.lab.hermes.alcf.anl.gov \\
        --token-file ~/.pbs_ingest/token --spool ~/.pbs_ingest/spool

Epoch is the process start time (seconds), so a restart never reuses a
(epoch, sequence) slot; sequence increases by one per batch.
"""

import argparse
import json
import logging
import os
import re
import signal
import socket
import subprocess
import time
from datetime import datetime, timezone
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

from . import client, protocol

log = logging.getLogger("pbs_ingest.collector")

# Target uncompressed batch size; well under protocol.MAX_BODY_BYTES.
DEFAULT_BATCH_BYTES = 8 * 1024 * 1024

# kind -> (command, top-level JSON object holding the records)
SOURCES = {
    "job": (["qstat", "-f", "-F", "json"], "Jobs"),
    "queue": (["qstat", "-Qf", "-F", "json"], "Queue"),
    "node": (["pbsnodes", "-a", "-F", "json"], "nodes"),
    "server": (["qstat", "-Bf", "-F", "json"], "Server"),
}
HISTORY = (["qstat", "-x", "-f", "-F", "json"], "Jobs")
# pbs_rstat has no JSON mode; its "-f" text is parsed into one dict per reservation.
RSTAT = ["pbs_rstat", "-f"]
# Bulky, unused by the dashboard (Aurora: ~1 MB of environment per cycle).
_RSTAT_DROP = frozenset({"Variable_List"})


def parse_rstat_full(text: str) -> Dict[str, Dict[str, str]]:
    """Parse ``pbs_rstat -f`` output into {reservation_id: {attribute: value}}.

    Blocks start with ``Resv ID: <id>``; attributes are ``key = value``; PBS
    wraps long values onto tab-indented continuation lines.
    """
    out: Dict[str, Dict[str, str]] = {}
    cur: Optional[Dict[str, str]] = None
    last: Optional[str] = None
    for raw in text.splitlines():
        if raw.startswith("Resv ID:"):
            cur = {}
            out[raw.split(":", 1)[1].strip()] = cur
            last = None
        elif cur is None or not raw.strip():
            continue
        elif raw[:1] in (" ", "\t") and " = " not in raw and last is not None:
            cur[last] += raw.strip()
        elif " = " in raw:
            key, value = raw.strip().split(" = ", 1)
            last = key.strip()
            cur[last] = value.strip()
    for rec in out.values():
        for k in _RSTAT_DROP:
            rec.pop(k, None)
    return out


def run_rstat(timeout: int) -> Dict[str, Dict[str, str]]:
    res = subprocess.run(RSTAT, capture_output=True, timeout=timeout, check=False)
    text = res.stdout.decode("utf-8", errors="ignore")
    if res.returncode != 0 and text.strip():
        raise RuntimeError("pbs_rstat -f exit=%d: %s" % (
            res.returncode, res.stderr[:300].decode("utf-8", "replace")))
    return parse_rstat_full(text)  # no reservations -> {} (still shipped as empty)

_BIG_NUM = re.compile(r'"([^"]+)":([0-9]{30,}),')


def clean_pbs_json(text: str) -> str:
    """Same repairs the production collector applies to PBS JSON output."""
    text = re.sub(r"[\x00-\x1f]", " ", text)
    text = text.replace("^array_index^\\", "")
    text = text.replace('^"^', '^\\"^')
    return _BIG_NUM.sub(lambda m: '"%s":"%s",' % (m.group(1), m.group(2)), text)


def run_pbs(cmd: List[str], timeout: int) -> Dict:
    res = subprocess.run(cmd, capture_output=True, timeout=timeout, check=False)
    if res.returncode != 0:
        raise RuntimeError("%s exit=%d: %s" % (" ".join(cmd), res.returncode,
                                               res.stderr[:300].decode("utf-8", "replace")))
    text = res.stdout.decode("utf-8", errors="ignore")
    return json.loads(clean_pbs_json(text)) if text.strip() else {}


def chunk_records(records: Iterable[Dict], max_bytes: int,
                  max_records: int = protocol.MAX_RECORDS) -> Iterator[List[Dict]]:
    batch, size = [], 0
    for rec in records:
        n = len(json.dumps(rec, ensure_ascii=False)) + 1
        if batch and (size + n > max_bytes or len(batch) >= max_records):
            yield batch
            batch, size = [], 0
        batch.append(rec)
        size += n
    if batch:
        yield batch


class Collector:
    def __init__(self, system: str, collector_id: str, spool: client.Spool,
                 uploader: client.Uploader, batch_bytes: int = DEFAULT_BATCH_BYTES,
                 history_every: int = 12, max_pending: int = 2000,
                 pbs_timeout: int = 180, runner=run_pbs, rstat_runner=run_rstat):
        self.system = system
        self.collector_id = collector_id
        self.spool = spool
        self.uploader = uploader
        self.batch_bytes = batch_bytes
        self.history_every = history_every
        self.max_pending = max_pending
        self.pbs_timeout = pbs_timeout
        self.runner = runner
        self.rstat_runner = rstat_runner
        self.epoch = int(time.time())
        self.sequence = 0
        self.cycle = 0

    def _snapshot(self) -> List[Tuple[str, List[Dict], datetime]]:
        sources = list(SOURCES.items())
        if self.history_every and self.cycle % self.history_every == 0:
            # qstat -x is a superset of qstat -f for jobs; use it instead.
            sources = [("job", HISTORY)] + [s for s in sources if s[0] != "job"]
        out = []
        for kind, (cmd, top) in sources:
            now = datetime.now(timezone.utc)
            try:
                data = self.runner(cmd, self.pbs_timeout).get(top) or {}
            except Exception as exc:  # one failing source must not stop the others
                log.error("source %s failed: %s", kind, exc)
                continue
            ts = protocol.format_timestamp(now)
            recs = [{"key": str(k), "observed_at": ts, "data": v}
                    for k, v in data.items() if isinstance(v, dict)]
            out.append((kind, recs, now))
        # Reservations: an empty list is still shipped, so the applier can tell
        # "no reservations now" from "nothing collected".
        now = datetime.now(timezone.utc)
        try:
            resv = self.rstat_runner(self.pbs_timeout)
        except Exception as exc:
            log.error("source reservation failed: %s", exc)
        else:
            ts = protocol.format_timestamp(now)
            entry = ("reservation", [{"key": k, "observed_at": ts, "data": v}
                                     for k, v in resv.items()], now)
            # The server batch marks a snapshot complete for the applier; ship
            # reservations before it so they are applied in the same cycle.
            idx = next((i for i, o in enumerate(out) if o[0] == "server"), len(out))
            out.insert(idx, entry)
        return out

    def run_once(self) -> Dict:
        stats = {"cycle": self.cycle, "batches": 0, "records": 0, "skipped": False}
        pending = len(self.spool.list_pending())
        if pending >= self.max_pending:
            log.warning("spool has %d pending batches (cap %d); skipping snapshot",
                        pending, self.max_pending)
            stats["skipped"] = True
        else:
            for kind, recs, now in self._snapshot():
                chunks = list(chunk_records(recs, self.batch_bytes)) or [[]]
                for i, chunk in enumerate(chunks):
                    body = protocol.build_envelope(
                        self.system, self.collector_id, kind, self.epoch, self.sequence,
                        chunk, complete=(len(chunks) == 1), collected_at=now)
                    self.spool.enqueue(body)
                    self.sequence += 1
                    stats["batches"] += 1
                    stats["records"] += len(chunk)
        report = self.uploader.drain()
        stats.update(acked=report.acknowledged, replayed=report.replayed,
                     rejected=report.rejected, stopped=report.stopped_reason,
                     pending=len(self.spool.list_pending()))
        self.cycle += 1
        return stats


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description="Parallel PBS collector pushing to the Hermes ingest API")
    p.add_argument("--system", required=True, choices=sorted(protocol.SYSTEMS))
    p.add_argument("--base-url", required=True)
    p.add_argument("--token-file", required=True)
    p.add_argument("--spool", required=True)
    p.add_argument("--collector-id",
                   default="par-" + socket.gethostname().split(".")[0].lower())
    p.add_argument("--interval", type=int, default=300, help="seconds between cycles")
    p.add_argument("--history-every", type=int, default=12,
                   help="use qstat -x every N cycles (0 = never)")
    p.add_argument("--batch-bytes", type=int, default=DEFAULT_BATCH_BYTES)
    p.add_argument("--once", action="store_true")
    p.add_argument("--log-file")
    a = p.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, filename=os.path.expanduser(a.log_file) if a.log_file else None,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    spool = client.Spool(os.path.expanduser(a.spool))
    uploader = client.Uploader(spool, a.base_url, os.path.expanduser(a.token_file),
                               log=lambda s: log.info("upload: %s", s))
    col = Collector(a.system, a.collector_id, spool, uploader,
                    batch_bytes=a.batch_bytes, history_every=a.history_every)
    log.info("start system=%s collector=%s epoch=%d interval=%ds", a.system,
             a.collector_id, col.epoch, a.interval)

    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    while not stop["flag"]:
        t0 = time.monotonic()
        try:
            log.info("cycle %s", json.dumps(col.run_once(), sort_keys=True))
        except client.CredentialFileError as exc:
            log.error("credential file problem: %s", exc)
            return 2
        except Exception:
            log.exception("cycle failed")
        if a.once:
            break
        while not stop["flag"] and time.monotonic() - t0 < a.interval:
            time.sleep(1)
    log.info("stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
