"""The collection path must look up job state only for the current snapshot's jobs.

Regression guard for the Hermes applier OOM: the job-state cache used to load
the latest job_history row of *every* job each cycle (~1.2M jobs on the
combined Aurora+Polaris database), only to discard all but the live ones.
"""
from datetime import datetime, timedelta, timezone

from pbs_monitor.config import Config
from pbs_monitor.database.connection import DatabaseManager
from pbs_monitor.database.models import JobHistory, JobState
from pbs_monitor.database.repositories import JobRepository


def _repo(tmp_path):
    cfg = Config("/nonexistent")
    cfg.database.url = f"sqlite:///{tmp_path / 'db.sqlite'}"
    DatabaseManager(cfg).create_tables()
    return JobRepository(cfg)


def test_latest_job_states_filters_and_picks_latest(tmp_path):
    repo = _repo(tmp_path)
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with repo.get_session() as s:
        for i in range(30):
            s.add(JobHistory(job_id=f"{i}.pbs", state=JobState.QUEUED, timestamp=t0))
        s.add(JobHistory(job_id="3.pbs", state=JobState.RUNNING, timestamp=t0 + timedelta(1)))
        s.commit()

    got = repo.get_latest_job_states(["3.pbs", "7.pbs", "missing.pbs", "3.pbs"])
    assert set(got) == {"3.pbs", "7.pbs"}
    assert got["3.pbs"].state.value == "R"
    assert repo.get_latest_job_states([]) == {}
    assert len(repo.get_latest_job_states()) == 30  # unrestricted call still works


def test_collector_cache_queries_only_current_jobs(monkeypatch):
    from pbs_monitor.data_collector import DataCollector

    asked = []

    class FakeRepo:
        def get_latest_job_states(self, job_ids=None):
            assert job_ids is not None, "unbounded full-table load on the collection path"
            asked.append(list(job_ids))
            return {}

    dc = DataCollector.__new__(DataCollector)
    dc._database_enabled = True
    dc._job_state_cache = {"cached.pbs": object()}
    import threading
    import logging
    dc._update_lock = threading.Lock()
    dc.logger = logging.getLogger("t")

    class F:
        def get_job_repository(self):
            return FakeRepo()
    dc._repository_factory = F()

    dc._populate_job_state_cache_if_needed(["a.pbs", "cached.pbs", "b.pbs"])
    assert asked == [["a.pbs", "b.pbs"]]
    dc._populate_job_state_cache_if_needed(["cached.pbs"])
    assert len(asked) == 1  # nothing missing -> no query
