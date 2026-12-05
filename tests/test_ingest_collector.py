"""Collector + PBS-kind protocol tests (no network, no PBS, no database)."""
import json
import os

import pytest

from pbs_monitor.ingest import client, collector, protocol


def test_pbs_kinds_accept_real_style_keys():
    for kind, key in [("job", "6612345.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov"),
                      ("job", "6612345[].polaris-pbs-01"), ("node", "x3004c0s1b0n0"),
                      ("queue", "debug-scaling"), ("server", "polaris-pbs-01")]:
        body = protocol.build_envelope("polaris", "c1", kind, 1, 0,
                                       [{"key": key, "observed_at": "2026-12-05T00:00:00Z",
                                         "data": {"x": 1}}])
        assert protocol.parse_batch(body).records[0].key == key


def test_pbs_kind_rejects_bad_key():
    body = protocol.encode_envelope({
        "protocol": protocol.PROTOCOL, "system": "polaris", "collector_id": "c1",
        "batch_id": "00000000-0000-4000-8000-000000000000", "kind": "job", "epoch": 0,
        "sequence": 0, "collected_at": "2026-12-05T00:00:00Z", "complete": True,
        "records": [{"key": "../etc", "observed_at": "2026-12-05T00:00:00Z", "data": {}}]})
    with pytest.raises(protocol.ProtocolError):
        protocol.parse_batch(body)


def test_clean_pbs_json_repairs():
    raw = '{"a":"x\ty","n":' + "0" * 40 + ',"b":"^"^"}'
    assert json.loads(collector.clean_pbs_json(raw))["n"] == "0" * 40


def test_chunking_respects_size():
    recs = [{"key": "k%d" % i, "data": {"pad": "x" * 100}} for i in range(100)]
    chunks = list(collector.chunk_records(recs, 1000))
    assert sum(len(c) for c in chunks) == 100 and len(chunks) > 5


class FakeUploader:
    def __init__(self, spool):
        self.spool = spool

    def drain(self):
        r = client.DrainReport()
        for p in self.spool.list_pending():
            protocol.parse_batch(open(p, "rb").read())
            self.spool.acknowledge(p)
            r.acknowledged += 1
        return r


def test_run_once_spools_every_kind(tmp_path):
    data = {
        "qstat -f -F json": {"Jobs": {"1.s": {"job_state": "R"}, "2.s": {"job_state": "Q"}}},
        "qstat -x -f -F json": {"Jobs": {"1.s": {}, "2.s": {}, "0.s": {"job_state": "F"}}},
        "qstat -Qf -F json": {"Queue": {"debug": {"enabled": "True"}}},
        "pbsnodes -a -F json": {"nodes": {"n1": {"state": "free"}}},
        "qstat -Bf -F json": {"Server": {"s": {"server_state": "Active"}}},
    }
    spool = client.Spool(str(tmp_path))
    col = collector.Collector("polaris", "c1", spool, FakeUploader(spool), history_every=2,
                              runner=lambda cmd, t: data[" ".join(cmd)])
    s0 = col.run_once()          # cycle 0 uses history
    assert s0["records"] == 3 + 1 + 1 + 1 and s0["acked"] == 4 and s0["pending"] == 0
    s1 = col.run_once()
    assert s1["records"] == 2 + 1 + 1 + 1 and col.sequence == 8


def test_failing_source_does_not_stop_cycle(tmp_path):
    def runner(cmd, t):
        if cmd[0] == "pbsnodes":
            raise RuntimeError("boom")
        return {}
    spool = client.Spool(str(tmp_path))
    col = collector.Collector("polaris", "c1", spool, FakeUploader(spool), runner=runner)
    s = col.run_once()
    assert s["batches"] == 3  # empty snapshots still recorded for job/queue/server
