"""
Wire protocol for PBS Monitor batch ingestion (``pbs-ingest/1``).

Standard library only, so the collector side can run on login-node Pythons
without extra dependencies.

Integrity and idempotency are defined over RAW BYTES, not over a JSON
re-serialization:

* The request body (after removing any ``Content-Encoding: gzip`` layer) is the
  UTF-8 JSON envelope produced by :func:`encode_envelope`.
* ``X-PBS-Content-SHA256`` carries the lowercase hex SHA-256 of exactly those
  bytes. The server recomputes it and rejects a mismatch.
* A collector spools the exact bytes it first produced and resends the same
  bytes on retry, so a replay is recognized by ``(system, collector_id,
  batch_id)`` plus an identical digest. The same batch ID with a different
  digest is a conflict, never a silent overwrite.

Envelope fields (all required, no others allowed)::

    protocol      "pbs-ingest/1"
    system        "aurora" | "polaris"   (must match the credential's system)
    collector_id  ^[a-z0-9][a-z0-9._-]{0,63}$
    batch_id      canonical lowercase UUID string
    kind          record family: "synthetic" (tests) or a PBS object kind
                  "job" | "queue" | "node" | "reservation" | "server"
    epoch         int >= 0, collector generation (bump on restart/reset)
    sequence      int >= 0, monotonically increasing within an epoch
    collected_at  UTC timestamp, "YYYY-MM-DDTHH:MM:SS[.ffffff]Z"
    complete      bool, whether the batch is a full snapshot of its section
    records       list of {"key": str, "observed_at": ts, "data": object}
"""

import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Optional, Tuple

PROTOCOL = "pbs-ingest/1"
SYSTEMS = frozenset({"aurora", "polaris"})
PBS_KINDS = frozenset({"job", "queue", "node", "reservation", "server"})
KINDS = frozenset({"synthetic"}) | PBS_KINDS

DIGEST_HEADER = "X-PBS-Content-SHA256"
CONTENT_TYPE = "application/json"

MAX_WIRE_BYTES = 16 * 1024 * 1024     # bytes on the wire (possibly gzip)
MAX_BODY_BYTES = 32 * 1024 * 1024     # bytes after removing gzip
MAX_RECORDS = 50_000
MAX_KEY_LENGTH = 255
MAX_INT = 2 ** 63 - 1

_COLLECTOR_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$")
_FIELDS = frozenset({
    "protocol", "system", "collector_id", "batch_id", "kind", "epoch",
    "sequence", "collected_at", "complete", "records",
})
_RECORD_FIELDS = frozenset({"key", "observed_at", "data"})
_PBS_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@:\[\]-]{0,254}$")


class ProtocolError(ValueError):
    """A request that violates the protocol. ``status`` is the HTTP code."""

    def __init__(self, code: str, message: str, status: int = 422):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status


@dataclass(frozen=True)
class Record:
    key: str
    observed_at: datetime
    data: Dict[str, Any]


@dataclass(frozen=True)
class Batch:
    protocol: str
    system: str
    collector_id: str
    batch_id: str
    kind: str
    epoch: int
    sequence: int
    collected_at: datetime
    complete: bool
    records: Tuple[Record, ...]


def body_sha256(body: bytes) -> str:
    """Lowercase hex SHA-256 of the exact body bytes."""
    return hashlib.sha256(body).hexdigest()


def is_hex_digest(value: Optional[str]) -> bool:
    return bool(value) and bool(_HEX64_RE.match(value))


def format_timestamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() != timezone.utc.utcoffset(None):
        raise ValueError("timestamp must be timezone-aware UTC")
    text = value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")
    return text + "Z"


def parse_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not _TS_RE.match(value):
        raise ProtocolError("invalid_timestamp",
                            "%s must be a UTC timestamp ending in Z" % field)
    try:
        parsed = datetime.strptime(
            value[:-1] if "." in value else value[:-1] + ".0",
            "%Y-%m-%dT%H:%M:%S.%f")
    except ValueError:
        raise ProtocolError("invalid_timestamp", "%s is not a valid date" % field)
    return parsed.replace(tzinfo=timezone.utc)


def _reject_duplicate_keys(pairs):
    out = {}
    for k, v in pairs:
        if k in out:
            raise ProtocolError("duplicate_json_key",
                                "duplicate JSON object key %r" % k, 400)
        out[k] = v
    return out


def _reject_constant(name):
    raise ProtocolError("invalid_json", "non-finite number %s" % name, 400)


def _int_field(obj: Dict[str, Any], field: str) -> int:
    value = obj[field]
    if isinstance(value, bool) or not isinstance(value, int) \
            or value < 0 or value > MAX_INT:
        raise ProtocolError("invalid_field",
                            "%s must be an integer in [0, 2^63-1]" % field)
    return value


def _key_pattern(kind: str, system: str):
    if kind == "synthetic":
        return re.compile(r"^syn-%s-[A-Za-z0-9._-]{1,200}$" % re.escape(system))
    if kind in PBS_KINDS:
        # PBS object identifiers: job IDs (incl. array "123[].server"), node,
        # queue, reservation and server names. System scoping comes from the
        # credential, not the key.
        return _PBS_KEY_RE
    raise ProtocolError("unknown_kind", "unsupported kind %r" % kind)


def parse_batch(body: bytes) -> Batch:
    """Strictly decode and validate an envelope. Raises ProtocolError."""
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        raise ProtocolError("invalid_encoding", "body is not UTF-8", 400)
    try:
        obj = json.loads(text, object_pairs_hook=_reject_duplicate_keys,
                         parse_constant=_reject_constant)
    except ProtocolError:
        raise
    except ValueError:
        raise ProtocolError("invalid_json", "body is not valid JSON", 400)
    if not isinstance(obj, dict):
        raise ProtocolError("invalid_envelope", "envelope must be an object")
    keys = set(obj)
    if keys != _FIELDS:
        missing = sorted(_FIELDS - keys)
        extra = sorted(keys - _FIELDS)
        raise ProtocolError("invalid_envelope",
                            "missing=%s unexpected=%s" % (missing, extra))
    if obj["protocol"] != PROTOCOL:
        raise ProtocolError("unsupported_protocol", "protocol must be %s" % PROTOCOL)
    system = obj["system"]
    if system not in SYSTEMS:
        raise ProtocolError("unknown_system", "unknown system")
    collector_id = obj["collector_id"]
    if not isinstance(collector_id, str) or not _COLLECTOR_RE.match(collector_id):
        raise ProtocolError("invalid_field", "collector_id is invalid")
    raw_batch_id = obj["batch_id"]
    try:
        canonical = str(uuid.UUID(raw_batch_id)) if isinstance(raw_batch_id, str) else None
    except ValueError:
        canonical = None
    if canonical is None or canonical != raw_batch_id:
        raise ProtocolError("invalid_field",
                            "batch_id must be a canonical lowercase UUID")
    kind = obj["kind"]
    if kind not in KINDS:
        raise ProtocolError("unknown_kind", "unsupported kind")
    epoch = _int_field(obj, "epoch")
    sequence = _int_field(obj, "sequence")
    collected_at = parse_timestamp(obj["collected_at"], "collected_at")
    complete = obj["complete"]
    if not isinstance(complete, bool):
        raise ProtocolError("invalid_field", "complete must be a boolean")
    raw_records = obj["records"]
    if not isinstance(raw_records, list):
        raise ProtocolError("invalid_field", "records must be a list")
    if len(raw_records) > MAX_RECORDS:
        raise ProtocolError("too_many_records",
                            "at most %d records per batch" % MAX_RECORDS, 413)
    pattern = _key_pattern(kind, system)
    seen = set()
    records = []
    for index, rec in enumerate(raw_records):
        if not isinstance(rec, dict) or set(rec) != _RECORD_FIELDS:
            raise ProtocolError("invalid_record",
                                "record %d must have exactly key/observed_at/data" % index)
        key = rec["key"]
        if not isinstance(key, str) or len(key) > MAX_KEY_LENGTH:
            raise ProtocolError("invalid_record", "record %d key is invalid" % index)
        if not pattern.match(key):
            # Includes keys that name another system's objects.
            raise ProtocolError("foreign_or_invalid_key",
                                "record %d key is not valid for system %s" % (index, system))
        if key in seen:
            raise ProtocolError("duplicate_record_key",
                                "record %d repeats key %s" % (index, key))
        seen.add(key)
        if not isinstance(rec["data"], dict):
            raise ProtocolError("invalid_record", "record %d data must be an object" % index)
        records.append(Record(key=key,
                              observed_at=parse_timestamp(rec["observed_at"],
                                                          "records[%d].observed_at" % index),
                              data=rec["data"]))
    return Batch(protocol=PROTOCOL, system=system, collector_id=collector_id,
                 batch_id=canonical, kind=kind, epoch=epoch, sequence=sequence,
                 collected_at=collected_at, complete=complete,
                 records=tuple(records))


def encode_envelope(envelope: Dict[str, Any]) -> bytes:
    """Deterministic UTF-8 JSON encoding used by collectors."""
    return json.dumps(envelope, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def build_envelope(system: str, collector_id: str, kind: str, epoch: int,
                   sequence: int, records: Iterable[Dict[str, Any]],
                   complete: bool = True, batch_id: Optional[str] = None,
                   collected_at: Optional[datetime] = None) -> bytes:
    """Build, encode and self-validate an envelope; returns body bytes."""
    envelope = {
        "protocol": PROTOCOL,
        "system": system,
        "collector_id": collector_id,
        "batch_id": batch_id or str(uuid.uuid4()),
        "kind": kind,
        "epoch": epoch,
        "sequence": sequence,
        "collected_at": format_timestamp(collected_at or datetime.now(timezone.utc)),
        "complete": complete,
        "records": list(records),
    }
    body = encode_envelope(envelope)
    parse_batch(body)  # never spool something the server would reject
    return body
