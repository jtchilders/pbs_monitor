"""
Collector-side durable spool and uploader for ``pbs-ingest/1``.

Standard library only (runs in the login-node venvs).

Durability contract:

* :meth:`Spool.enqueue` writes the exact envelope bytes to ``pending/`` with
  write-to-temp, fsync(file), rename, fsync(dir). Once it returns, the batch
  survives a crash or power loss of the collector host.
* :meth:`Uploader.drain` sends pending batches oldest-first and deletes a file
  ONLY after a 201 (created) or 200 (replayed) whose receipt matches the batch
  ID and digest. Every other outcome keeps the bytes on disk.
* Retryable outcomes (network error, timeout, 408/425/429/5xx) back off with
  jitter and stop the drain so ordering is preserved.
* 401 (credential) keeps the file and stops; it needs an operator.
* 409 and other 4xx move the file to ``rejected/`` with a reason file; the
  server will never accept those exact bytes.

The token is read from a file that must be mode 0600 and owned by the user, in
a directory no looser than 0700.
"""

import gzip
import json
import os
import random
import ssl
import stat
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Callable, List, Optional

from . import protocol

BATCH_PATH = "/api/ingest/v1/batches"
RETRYABLE = frozenset({408, 425, 429, 500, 502, 503, 504})


class CredentialFileError(RuntimeError):
    pass


def read_token_file(path: str) -> str:
    """Read a token, refusing files or directories readable by others."""
    st = os.stat(path)
    parent = os.stat(os.path.dirname(os.path.abspath(path)))
    if st.st_uid != os.getuid() or parent.st_uid != os.getuid():
        raise CredentialFileError("token file and directory must be owned by the user")
    if stat.S_IMODE(st.st_mode) & 0o077:
        raise CredentialFileError("token file must be mode 0600 or stricter")
    if stat.S_IMODE(parent.st_mode) & 0o077:
        raise CredentialFileError("token directory must be mode 0700 or stricter")
    with open(path, "r", encoding="ascii") as fh:
        token = fh.read().strip()
    if not token or any(c.isspace() for c in token):
        raise CredentialFileError("token file is empty or malformed")
    return token


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Spool:
    def __init__(self, root: str):
        self.root = root
        self.pending = os.path.join(root, "pending")
        self.rejected = os.path.join(root, "rejected")
        self.tmp = os.path.join(root, "tmp")
        for d in (root, self.pending, self.rejected, self.tmp):
            os.makedirs(d, mode=0o700, exist_ok=True)

    def enqueue(self, body: bytes) -> str:
        """Durably store envelope bytes. Name sorts by (epoch, sequence)."""
        batch = protocol.parse_batch(body)
        name = "%020d-%020d-%s.json" % (batch.epoch, batch.sequence, batch.batch_id)
        final = os.path.join(self.pending, name)
        if os.path.exists(final):
            with open(final, "rb") as fh:
                if fh.read() != body:
                    raise RuntimeError("spool already holds different bytes for %s" % name)
            return final
        tmp = os.path.join(self.tmp, name + ".%d.tmp" % os.getpid())
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(body)
                fh.flush()
                os.fsync(fh.fileno())
            os.rename(tmp, final)
            _fsync_dir(self.pending)
        except BaseException:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise
        return final

    def list_pending(self) -> List[str]:
        return sorted(os.path.join(self.pending, n) for n in os.listdir(self.pending)
                      if n.endswith(".json"))

    def acknowledge(self, path: str) -> None:
        os.unlink(path)
        _fsync_dir(self.pending)

    def reject(self, path: str, reason: dict) -> None:
        dest = os.path.join(self.rejected, os.path.basename(path))
        with open(dest + ".reason.json", "w", encoding="utf-8") as fh:
            json.dump(reason, fh, sort_keys=True)
        os.rename(path, dest)
        _fsync_dir(self.pending)
        _fsync_dir(self.rejected)


@dataclass
class SendResult:
    status: int            # HTTP status, or 0 for transport failure
    body: dict
    error: str = ""


def send_batch(base_url: str, token: str, body: bytes, timeout: float = 60.0,
               compress: bool = True, context: Optional[ssl.SSLContext] = None,
               opener: Optional[urllib.request.OpenerDirector] = None) -> SendResult:
    digest = protocol.body_sha256(body)
    data = gzip.compress(body, mtime=0) if compress else body
    headers = {
        "Content-Type": protocol.CONTENT_TYPE,
        protocol.DIGEST_HEADER: digest,
        "Authorization": "Bearer " + token,
        "User-Agent": "pbs-monitor-ingest-client/0.1",
    }
    if compress:
        headers["Content-Encoding"] = "gzip"
    req = urllib.request.Request(base_url.rstrip("/") + BATCH_PATH, data=data,
                                 headers=headers, method="POST")
    if opener is None:
        # Direct connection: never route machine credentials through a proxy.
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPSHandler(context=context or ssl.create_default_context()))
    try:
        with opener.open(req, timeout=timeout) as resp:
            return SendResult(resp.status, _json(resp.read()))
    except urllib.error.HTTPError as exc:
        return SendResult(exc.code, _json(exc.read()))
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return SendResult(0, {}, type(exc).__name__)


def _json(raw: bytes) -> dict:
    try:
        value = json.loads(raw.decode("utf-8"))
        return value if isinstance(value, dict) else {}
    except (ValueError, UnicodeDecodeError):
        return {}


@dataclass
class DrainReport:
    acknowledged: int = 0
    replayed: int = 0
    rejected: int = 0
    attempts: int = 0
    stopped_reason: str = ""


class Uploader:
    def __init__(self, spool: Spool, base_url: str, token_path: str,
                 max_attempts: int = 8, base_delay: float = 1.0, max_delay: float = 60.0,
                 sender: Callable[..., SendResult] = send_batch,
                 sleep: Callable[[float], None] = time.sleep,
                 log: Callable[[str], None] = lambda s: None):
        self.spool = spool
        self.base_url = base_url
        self.token_path = token_path
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.sender = sender
        self.sleep = sleep
        self.log = log

    def drain(self, limit: Optional[int] = None) -> DrainReport:
        report = DrainReport()
        token = read_token_file(self.token_path)
        for path in self.spool.list_pending()[:limit]:
            with open(path, "rb") as fh:
                body = fh.read()
            batch = protocol.parse_batch(body)
            digest = protocol.body_sha256(body)
            delay = self.base_delay
            for attempt in range(1, self.max_attempts + 1):
                report.attempts += 1
                res = self.sender(self.base_url, token, body)
                rid = res.body.get("request_id", "-")
                if res.status in (200, 201):
                    if (res.body.get("batch_id") != batch.batch_id
                            or res.body.get("content_sha256") != digest):
                        report.stopped_reason = "receipt_mismatch"
                        self.log("receipt mismatch for %s rid=%s" % (batch.batch_id, rid))
                        return report
                    self.spool.acknowledge(path)
                    if res.status == 201:
                        report.acknowledged += 1
                    else:
                        report.replayed += 1
                    self.log("ack %s %s receipt=%s rid=%s" % (
                        batch.batch_id, res.body.get("outcome"),
                        res.body.get("receipt_id"), rid))
                    break
                if res.status == 401:
                    report.stopped_reason = "credential_rejected:%s" % res.body.get("error")
                    self.log("credential rejected (%s); batches kept" % res.body.get("error"))
                    return report
                if res.status == 0 or res.status in RETRYABLE:
                    self.log("retryable status=%s err=%s attempt=%d %s rid=%s" % (
                        res.status, res.error or res.body.get("error"), attempt,
                        batch.batch_id, rid))
                    if attempt == self.max_attempts:
                        report.stopped_reason = "retries_exhausted"
                        return report
                    self.sleep(min(self.max_delay, delay) * random.uniform(0.5, 1.0))
                    delay *= 2
                    continue
                self.spool.reject(path, {"status": res.status, "response": res.body})
                report.rejected += 1
                self.log("rejected %s status=%s err=%s rid=%s" % (
                    batch.batch_id, res.status, res.body.get("error"), rid))
                break
        return report
