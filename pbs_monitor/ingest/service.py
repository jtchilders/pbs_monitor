"""
Batch ingestion endpoint for PBS Monitor collectors.

    POST /api/ingest/v1/batches
        Authorization: Bearer <per-system token>
        Content-Type: application/json
        Content-Encoding: gzip            (optional)
        X-PBS-Content-SHA256: <sha256 of the uncompressed body>

    201 created   batch committed; body is the durable receipt
    200 replayed  same batch ID and digest already committed; same receipt
    400 bad header/JSON, 401 credential, 403 wrong system, 409 conflict,
    413 too large, 415 bad media/encoding, 422 protocol, 503 retry later

    GET /api/ingest/v1/health   liveness only, no database detail

A 2xx is sent only after the database COMMIT has returned. Any outcome that is
not known to be committed is reported as 503 so the collector retries; the
retry is then answered from the receipt table.

Run: ``uvicorn pbs_monitor.ingest.service:app`` with libpq environment
variables (PGHOST, PGDATABASE, PGUSER, PGPASSWORD, ...) for the service role.
"""

import logging
import os
import uuid
import zlib
from datetime import datetime, timezone
from typing import Callable, Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from . import auth, protocol
from .store import PgStore, StoreUnavailable

PREFIX = "/api/ingest/v1"
SERVICE_VERSION = "pbs-ingest-service/0.1"

logger = logging.getLogger("pbs_monitor.ingest")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _error(status: int, code: str, message: str, request_id: str,
           headers: Optional[dict] = None) -> JSONResponse:
    h = {"X-Request-ID": request_id, "Cache-Control": "no-store"}
    if headers:
        h.update(headers)
    return JSONResponse({"error": code, "message": message,
                         "request_id": request_id}, status_code=status, headers=h)


class _TooLarge(Exception):
    pass


async def _read_body(request: Request, limit: int) -> bytes:
    declared = request.headers.get("content-length")
    if declared is not None:
        try:
            if int(declared) > limit:
                raise _TooLarge()
        except ValueError:
            raise _TooLarge()
    chunks, size = [], 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise _TooLarge()
        chunks.append(chunk)
    return b"".join(chunks)


def _gunzip(data: bytes, limit: int) -> bytes:
    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
    out = d.decompress(data, limit + 1)
    if len(out) > limit or d.unconsumed_tail:
        raise _TooLarge()
    out += d.flush()
    if len(out) > limit:
        raise _TooLarge()
    if not d.eof or d.unused_data:
        raise ValueError("truncated or trailing gzip data")
    return out


def create_app(store, now: Callable[[], datetime] = _utcnow) -> FastAPI:
    app = FastAPI(title="PBS Monitor ingest", docs_url=None, redoc_url=None,
                  openapi_url=None)

    @app.get(PREFIX + "/health")
    async def health():
        return JSONResponse({"status": "ok", "service": SERVICE_VERSION},
                            headers={"Cache-Control": "no-store"})

    @app.post(PREFIX + "/batches")
    async def post_batch(request: Request):
        rid = uuid.uuid4().hex[:16]
        log: dict = {"rid": rid}

        def done(resp, outcome):
            log["status"] = resp.status_code
            log["outcome"] = outcome
            logger.info("ingest %s", " ".join("%s=%s" % kv for kv in sorted(log.items())))
            return resp

        # 1. Credential (header only; body not read for unauthenticated callers).
        token = auth.extract_bearer(request.headers.get("authorization"))
        try:
            result = await run_in_threadpool(auth.verify, token, store.lookup_token, now())
        except StoreUnavailable:
            return done(_error(503, "store_unavailable", "retry later", rid,
                               {"Retry-After": "5"}), "auth_store_unavailable")
        log["token_id"] = result.token_id or "-"
        if not result.ok:
            if result.reason == "missing":
                return done(_error(401, "missing_credential", "bearer token required",
                                   rid, {"WWW-Authenticate": "Bearer"}), "auth_missing")
            code = {"expired": "credential_expired",
                    "revoked": "credential_revoked"}.get(result.reason, "invalid_credential")
            return done(_error(401, code, "credential rejected", rid,
                               {"WWW-Authenticate": "Bearer"}), "auth_" + result.reason)
        log["auth_system"] = result.system

        # 2. Headers.
        ctype = (request.headers.get("content-type") or "").split(";")[0].strip().lower()
        if ctype != protocol.CONTENT_TYPE:
            return done(_error(415, "unsupported_media_type",
                               "Content-Type must be application/json", rid), "bad_ctype")
        encoding = (request.headers.get("content-encoding") or "identity").strip().lower()
        if encoding not in ("identity", "gzip"):
            return done(_error(415, "unsupported_encoding",
                               "Content-Encoding must be identity or gzip", rid), "bad_enc")
        claimed = (request.headers.get(protocol.DIGEST_HEADER) or "").strip().lower()
        if not protocol.is_hex_digest(claimed):
            return done(_error(400, "missing_digest",
                               "%s must be a hex SHA-256" % protocol.DIGEST_HEADER, rid),
                        "bad_digest_header")

        # 3. Body.
        try:
            wire = await _read_body(request, protocol.MAX_WIRE_BYTES)
            body = _gunzip(wire, protocol.MAX_BODY_BYTES) if encoding == "gzip" else wire
        except _TooLarge:
            return done(_error(413, "payload_too_large", "request body too large", rid),
                        "too_large")
        except (ValueError, zlib.error):
            return done(_error(400, "invalid_gzip", "body is not valid gzip", rid),
                        "bad_gzip")
        log["wire_bytes"] = len(wire)
        digest = protocol.body_sha256(body)
        if digest != claimed:
            return done(_error(400, "digest_mismatch",
                               "body does not match %s" % protocol.DIGEST_HEADER, rid),
                        "digest_mismatch")

        # 4. Protocol and authorization of the declared system.
        try:
            batch = protocol.parse_batch(body)
        except protocol.ProtocolError as exc:
            return done(_error(exc.status, exc.code, exc.message, rid), "protocol")
        log.update(system=batch.system, collector=batch.collector_id,
                   batch=batch.batch_id, records=len(batch.records))
        if batch.system != result.system:
            return done(_error(403, "system_not_authorized",
                               "credential is not valid for this system", rid),
                        "cross_system")

        # 5. Durable commit.
        try:
            res = await run_in_threadpool(store.commit_batch, batch, digest, result.token_id)
        except StoreUnavailable:
            return done(_error(503, "store_unavailable", "retry later", rid,
                               {"Retry-After": "5"}), "store_unavailable")
        except Exception:
            logger.exception("ingest rid=%s unexpected failure", rid)
            return done(_error(503, "commit_failed", "batch not committed; retry", rid,
                               {"Retry-After": "5"}), "commit_failed")
        if res.outcome == "conflict":
            return done(_error(409, "batch_id_conflict",
                               "batch_id already committed with different content", rid),
                        "conflict")
        if res.outcome == "sequence_reused":
            return done(_error(409, "sequence_reused",
                               "epoch/sequence already used by another batch_id", rid),
                        "sequence_reused")
        body_out = dict(res.receipt)
        body_out["outcome"] = res.outcome
        body_out["request_id"] = rid
        log["receipt"] = body_out["receipt_id"]
        status = 201 if res.outcome == "created" else 200
        return done(JSONResponse(body_out, status_code=status,
                                 headers={"X-Request-ID": rid, "Cache-Control": "no-store"}),
                    res.outcome)

    return app


def _app_from_env() -> FastAPI:
    logging.basicConfig(level=os.environ.get("PBS_INGEST_LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return create_app(PgStore(os.environ.get("PBS_INGEST_DSN", ""),
                              maxconn=int(os.environ.get("PBS_INGEST_MAX_CONN", "8"))))


def __getattr__(name):  # lazy so importing the module never opens a pool
    if name == "app":
        return _app_from_env()
    raise AttributeError(name)
