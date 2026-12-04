"""
Machine credentials for batch ingestion.

Token format: ``pbsi_<token_id>_<secret>`` where ``token_id`` is 12 lowercase
hex characters (safe to log) and ``secret`` is 43 base64url characters
(256 bits from ``secrets``). The server stores only SHA-256 of the full token
string plus metadata (system, expiry, revocation). A token authorizes ingest
for exactly one system. Standard library only.
"""

import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Optional, Tuple

TOKEN_PREFIX = "pbsi"
_TOKEN_RE = re.compile(r"^pbsi_([0-9a-f]{12})_([A-Za-z0-9_-]{43})$")
_DUMMY_HASH = hashlib.sha256(b"pbsi-dummy").digest()


@dataclass(frozen=True)
class TokenRecord:
    token_id: str
    system: str
    token_sha256: bytes
    expires_at: datetime
    revoked_at: Optional[datetime]


@dataclass(frozen=True)
class AuthResult:
    ok: bool
    reason: str                      # ok|missing|malformed|unknown|mismatch|revoked|expired
    token_id: Optional[str] = None
    system: Optional[str] = None


def generate_token() -> Tuple[str, str, bytes]:
    """Return ``(token_id, token, sha256)``. The token must go only to a 0600 file."""
    token_id = secrets.token_hex(6)
    token = "%s_%s_%s" % (TOKEN_PREFIX, token_id, secrets.token_urlsafe(32))
    assert _TOKEN_RE.match(token)
    return token_id, token, token_hash(token)


def token_hash(token: str) -> bytes:
    return hashlib.sha256(token.encode("ascii")).digest()


def parse_token(token: str) -> Optional[str]:
    """Return the token_id if well-formed, else None."""
    m = _TOKEN_RE.match(token or "")
    return m.group(1) if m else None


def extract_bearer(header_value: Optional[str]) -> Optional[str]:
    if not header_value:
        return None
    scheme, _, value = header_value.strip().partition(" ")
    if scheme.lower() != "bearer":
        return None
    value = value.strip()
    return value or None


def verify(token: Optional[str], lookup: Callable[[str], Optional[TokenRecord]],
           now: datetime) -> AuthResult:
    """Verify a presented token. ``lookup`` may raise to signal store failure."""
    if not token:
        return AuthResult(False, "missing")
    token_id = parse_token(token)
    if token_id is None:
        return AuthResult(False, "malformed")
    record = lookup(token_id)
    presented = token_hash(token)
    if record is None:
        hmac.compare_digest(presented, _DUMMY_HASH)
        return AuthResult(False, "unknown", token_id=token_id)
    if not hmac.compare_digest(presented, bytes(record.token_sha256)):
        return AuthResult(False, "mismatch", token_id=token_id)
    if record.revoked_at is not None:
        return AuthResult(False, "revoked", token_id=token_id, system=record.system)
    if record.expires_at <= now:
        return AuthResult(False, "expired", token_id=token_id, system=record.system)
    return AuthResult(True, "ok", token_id=token_id, system=record.system)
