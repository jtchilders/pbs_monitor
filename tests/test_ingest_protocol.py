"""Unit tests for pbs_monitor.ingest: protocol, auth, spool/uploader (no DB)."""

import gzip
import json
import os
import stat
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from pbs_monitor.ingest import auth, client, protocol

NOW = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)


def rec(key, data=None, observed=NOW):
    return {"key": key, "observed_at": protocol.format_timestamp(observed),
            "data": data if data is not None else {"v": 1}}


def env(system="aurora", seq=1, records=None, **kw):
    return protocol.build_envelope(
        system, "c1", "synthetic", 0, seq,
        records if records is not None else [rec("syn-%s-a" % system)],
        collected_at=NOW, **kw)


def raw(obj):
    return json.dumps(obj).encode()


def base_obj():
    return json.loads(env())


# ---------------------------------------------------------------- protocol

def test_roundtrip_and_deterministic_encoding():
    bid = str(uuid.uuid4())
    a = env(batch_id=bid)
    b = env(batch_id=bid)
    assert a == b
    batch = protocol.parse_batch(a)
    assert batch.system == "aurora" and batch.batch_id == bid
    assert batch.records[0].observed_at == NOW


@pytest.mark.parametrize("mutate,code", [
    (lambda o: o.update(protocol="pbs-ingest/2"), "unsupported_protocol"),
    (lambda o: o.update(system="crux"), "unknown_system"),
    (lambda o: o.update(collector_id="Bad Id"), "invalid_field"),
    (lambda o: o.update(batch_id="not-a-uuid"), "invalid_field"),
    (lambda o: o.update(batch_id=o["batch_id"].upper()), "invalid_field"),
    (lambda o: o.update(kind="jobs"), "unknown_kind"),
    (lambda o: o.update(epoch=-1), "invalid_field"),
    (lambda o: o.update(sequence=True), "invalid_field"),
    (lambda o: o.update(sequence=2 ** 63), "invalid_field"),
    (lambda o: o.update(collected_at="2026-12-04T12:00:00+00:00"), "invalid_timestamp"),
    (lambda o: o.update(collected_at="2026-13-04T12:00:00Z"), "invalid_timestamp"),
    (lambda o: o.update(complete="yes"), "invalid_field"),
    (lambda o: o.update(extra=1), "invalid_envelope"),
    (lambda o: o.pop("records"), "invalid_envelope"),
    (lambda o: o.update(records={}), "invalid_field"),
    (lambda o: o["records"].append(o["records"][0]), "duplicate_record_key"),
    (lambda o: o["records"][0].update(key="syn-polaris-a"), "foreign_or_invalid_key"),
    (lambda o: o["records"][0].update(key="aurora-a"), "foreign_or_invalid_key"),
    (lambda o: o["records"][0].update(data=[1]), "invalid_record"),
    (lambda o: o["records"][0].update(extra=1), "invalid_record"),
])
def test_rejects_invalid_envelopes(mutate, code):
    obj = base_obj()
    mutate(obj)
    with pytest.raises(protocol.ProtocolError) as ei:
        protocol.parse_batch(raw(obj))
    assert ei.value.code == code


def test_rejects_duplicate_json_keys_nan_and_non_utf8():
    body = env()
    dup = body[:-1] + b',"system":"polaris"}'
    for bad, code in [(dup, "duplicate_json_key"),
                      (body.replace(b'"epoch":0', b'"epoch":NaN'), "invalid_json"),
                      (b"\xff\xfe", "invalid_encoding"),
                      (b"[]", "invalid_envelope"),
                      (b"{", "invalid_json")]:
        with pytest.raises(protocol.ProtocolError) as ei:
            protocol.parse_batch(bad)
        assert ei.value.code == code, bad[:40]


def test_too_many_records_is_413():
    obj = base_obj()
    obj["records"] = [rec("syn-aurora-%d" % i) for i in range(protocol.MAX_RECORDS + 1)]
    with pytest.raises(protocol.ProtocolError) as ei:
        protocol.parse_batch(raw(obj))
    assert ei.value.status == 413


def test_build_envelope_refuses_invalid():
    with pytest.raises(protocol.ProtocolError):
        protocol.build_envelope("aurora", "c1", "synthetic", 0, 1,
                                [rec("syn-polaris-x")], collected_at=NOW)


def test_naive_timestamp_refused():
    with pytest.raises(ValueError):
        protocol.format_timestamp(datetime(2026, 1, 1))


# ---------------------------------------------------------------- auth

def _store_with(**over):
    tid, token, h = auth.generate_token()
    fields = dict(token_id=tid, system="aurora", token_sha256=h,
                  expires_at=NOW + timedelta(days=1), revoked_at=None)
    fields.update(over)
    record = auth.TokenRecord(**fields)
    return token, (lambda t: record if t == tid else None)


def test_token_format_and_entropy():
    tid, token, h = auth.generate_token()
    assert auth.parse_token(token) == tid
    assert len(token.split("_", 2)[2]) == 43 and len(h) == 32
    assert auth.generate_token()[1] != token


def test_verify_outcomes():
    token, lookup = _store_with()
    assert auth.verify(token, lookup, NOW) == auth.AuthResult(
        True, "ok", auth.parse_token(token), "aurora")
    assert auth.verify(None, lookup, NOW).reason == "missing"
    assert auth.verify("garbage", lookup, NOW).reason == "malformed"
    other = auth.generate_token()[1]
    assert auth.verify(other, lookup, NOW).reason == "unknown"
    forged = token[:-1] + ("A" if token[-1] != "A" else "B")
    assert auth.verify(forged, lookup, NOW).reason == "mismatch"
    t2, l2 = _store_with(expires_at=NOW)
    assert auth.verify(t2, l2, NOW).reason == "expired"
    t3, l3 = _store_with(revoked_at=NOW - timedelta(seconds=1))
    assert auth.verify(t3, l3, NOW).reason == "revoked"


def test_extract_bearer():
    assert auth.extract_bearer("Bearer abc") == "abc"
    assert auth.extract_bearer("bearer  abc ") == "abc"
    assert auth.extract_bearer("Basic abc") is None
    assert auth.extract_bearer("Bearer ") is None
    assert auth.extract_bearer(None) is None


# ---------------------------------------------------------------- spool/uploader

@pytest.fixture
def token_file(tmp_path):
    d = tmp_path / "cred"
    d.mkdir(mode=0o700)
    f = d / "token"
    f.write_text(auth.generate_token()[1] + "\n")
    f.chmod(0o600)
    return str(f)


def test_token_file_permissions(token_file):
    assert client.read_token_file(token_file).startswith("pbsi_")
    os.chmod(token_file, 0o640)
    with pytest.raises(client.CredentialFileError):
        client.read_token_file(token_file)
    os.chmod(token_file, 0o600)
    os.chmod(os.path.dirname(token_file), 0o755)
    with pytest.raises(client.CredentialFileError):
        client.read_token_file(token_file)


def test_spool_enqueue_is_durable_and_idempotent(tmp_path):
    sp = client.Spool(str(tmp_path / "spool"))
    body = env()
    p = sp.enqueue(body)
    assert sp.enqueue(body) == p
    assert stat.S_IMODE(os.stat(p).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(sp.pending).st_mode) == 0o700
    assert open(p, "rb").read() == body and os.listdir(sp.tmp) == []


def test_spool_orders_by_epoch_sequence(tmp_path):
    sp = client.Spool(str(tmp_path / "s"))
    for seq in (10, 2, 33):
        sp.enqueue(env(seq=seq))
    seqs = [protocol.parse_batch(open(p, "rb").read()).sequence for p in sp.list_pending()]
    assert seqs == [2, 10, 33]


class FakeServer:
    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def __call__(self, base_url, token, body):
        self.calls.append(body)
        status = self.script.pop(0)
        if status in (200, 201):
            b = protocol.parse_batch(body)
            return client.SendResult(status, {"batch_id": b.batch_id,
                                              "content_sha256": protocol.body_sha256(body),
                                              "receipt_id": 1, "outcome": "x"})
        if status == "badreceipt":
            return client.SendResult(201, {"batch_id": str(uuid.uuid4()),
                                           "content_sha256": "0" * 64})
        return client.SendResult(status, {"error": "e%s" % status})


def _uploader(tmp_path, token_file, script, **kw):
    sp = client.Spool(str(tmp_path / "s"))
    srv = FakeServer(script)
    up = client.Uploader(sp, "https://x", token_file, sender=srv,
                         sleep=lambda s: None, **kw)
    return sp, srv, up


def test_retry_then_ack_resends_identical_bytes(tmp_path, token_file):
    sp, srv, up = _uploader(tmp_path, token_file, [0, 503, 200])
    body = env()
    sp.enqueue(body)
    r = up.drain()
    assert (r.replayed, r.attempts, sp.list_pending()) == (1, 3, [])
    assert srv.calls == [body, body, body]


def test_credential_rejection_keeps_batches(tmp_path, token_file):
    sp, srv, up = _uploader(tmp_path, token_file, [401])
    sp.enqueue(env(seq=1))
    sp.enqueue(env(seq=2))
    r = up.drain()
    assert r.stopped_reason.startswith("credential_rejected")
    assert len(sp.list_pending()) == 2 and len(srv.calls) == 1


def test_retries_exhausted_keeps_batch_and_order(tmp_path, token_file):
    sp, srv, up = _uploader(tmp_path, token_file, [503] * 3, max_attempts=3)
    sp.enqueue(env(seq=1))
    sp.enqueue(env(seq=2))
    r = up.drain()
    assert r.stopped_reason == "retries_exhausted" and len(sp.list_pending()) == 2
    assert all(protocol.parse_batch(c).sequence == 1 for c in srv.calls)


def test_conflict_moves_to_rejected_and_continues(tmp_path, token_file):
    sp, srv, up = _uploader(tmp_path, token_file, [409, 201])
    sp.enqueue(env(seq=1))
    sp.enqueue(env(seq=2))
    r = up.drain()
    assert (r.rejected, r.acknowledged, sp.list_pending()) == (1, 1, [])
    names = sorted(os.listdir(sp.rejected))
    assert len(names) == 2 and names[1].endswith(".reason.json")


def test_mismatched_receipt_is_not_acknowledged(tmp_path, token_file):
    sp, srv, up = _uploader(tmp_path, token_file, ["badreceipt"])
    sp.enqueue(env())
    r = up.drain()
    assert r.stopped_reason == "receipt_mismatch" and len(sp.list_pending()) == 1


def test_send_batch_gzip_headers_and_no_proxy(monkeypatch):
    captured = {}

    class FakeResp:
        status = 201

        def read(self):
            return b'{"ok":1}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class FakeOpener:
        def open(self, req, timeout):
            captured["req"] = req
            return FakeResp()

    body = env()
    res = client.send_batch("https://h/", "tok", body, opener=FakeOpener())
    req = captured["req"]
    assert res.status == 201
    assert req.full_url == "https://h/api/ingest/v1/batches"
    assert gzip.decompress(req.data) == body
    assert req.get_header("Content-encoding") == "gzip"
    assert req.get_header("X-pbs-content-sha256") == protocol.body_sha256(body)
    assert req.get_header("Authorization") == "Bearer tok"
