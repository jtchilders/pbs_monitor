"""Reservations through the Hermes ingest path (collector parse -> applier render)."""
from pbs_monitor.ingest.applier import RawPBSCommands
from pbs_monitor.ingest.collector import Collector, parse_rstat_full

RSTAT_F = """Resv ID: R9216170.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov
Reserve_Name = isc2027
Reserve_Owner = alice@aurora-pbs-0001.hostmgmt6100.cm.aurora.alcf.anl.gov
reserve_state = RESV_CONFIRMED
reserve_start = Thu Dec 17 20:00:00 2026
reserve_end = Fri Dec 18 00:15:00 2026
reserve_duration = 15300
queue = R9216170
Resource_List.ncpus = 26624
Resource_List.nodect = 128
Resource_List.walltime = 04:15:00
resv_nodes = (x4415c3s2b0n0:ncpus=208:ngpus=6)+(x4415c3s6b0n0:ncpus=208:ngpus=6)+(x441
	5c5s4b0n0:ncpus=208:ngpus=6)
Variable_List = PBS_O_LOGNAME=alice,PBS_O_HOME=/home/alice
	,PBS_O_PATH=/usr/bin
Authorized_Users = alice,bob
server = aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov

Resv ID: M9216999.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov
Reserve_Name = maint
Reserve_Owner = root@aurora-pbs-0001
reserve_state = RESV_RUNNING
reserve_start = Thu Dec 17 08:00:00 2026
reserve_end = Thu Dec 17 20:00:00 2026
reserve_duration = 43200
queue = M9216999
Resource_List.nodect = 4
"""


def test_parse_rstat_full_handles_continuations_and_drops_env():
    out = parse_rstat_full(RSTAT_F)
    assert list(out) == ["R9216170.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov",
                         "M9216999.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov"]
    r = out["R9216170.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov"]
    assert r["resv_nodes"].endswith("(x4415c5s4b0n0:ncpus=208:ngpus=6)")
    assert "Variable_List" not in r
    assert r["Authorized_Users"] == "alice,bob"
    assert parse_rstat_full("") == {}


class _Snap:
    def __init__(self, resv): self._r = resv
    def reservations(self): return self._r


def test_applier_round_trip_uses_production_parser():
    cmds = RawPBSCommands(lambda: _Snap(parse_rstat_full(RSTAT_F)))
    got = {r.reservation_id: r for r in cmds.pbs_rstat_all_detailed()}
    r = got["R9216170.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov"]
    assert (r.reservation_name, r.owner, r.queue, r.nodes) == ("isc2027", "alice", "R9216170", 128)
    assert r.start_time.isoformat() == "2026-12-17T20:00:00"
    assert r.duration_seconds == 15300
    assert "x4415c5s4b0n0" in r.reserved_nodes
    assert got["M9216999.aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov"].nodes == 4


def test_applier_no_reservations():
    assert RawPBSCommands(lambda: _Snap({})).pbs_rstat_all_detailed() == []


class _Spool:
    def __init__(self): self.bodies = []
    def enqueue(self, b): self.bodies.append(b)
    def list_pending(self): return []


class _Up:
    class R: acknowledged = replayed = rejected = 0; stopped_reason = ""
    def drain(self): return self.R()


def _collector(rstat):
    import json
    data = {"Jobs": {}, "Queue": {}, "nodes": {}, "Server": {"s": {"x": 1}}}
    run = lambda cmd, t: {k: v for k, v in data.items()}
    c = Collector("aurora", "c1", _Spool(), _Up(), runner=run, rstat_runner=rstat, history_every=0)
    c.run_once()
    return [json.loads(b)["kind"] for b in c.spool.bodies], c


def test_collector_ships_reservations_before_server_even_when_empty():
    kinds, _ = _collector(lambda t: {})
    assert kinds.index("reservation") < kinds.index("server")


def test_collector_rstat_failure_does_not_stop_snapshot():
    def boom(t): raise RuntimeError("rstat down")
    kinds, _ = _collector(boom)
    assert "reservation" not in kinds and "server" in kinds
