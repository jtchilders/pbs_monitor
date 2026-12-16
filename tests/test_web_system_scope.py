"""Dashboard system scoping: one web instance must only see its cluster's jobs."""
from datetime import datetime, timezone

from sqlalchemy import create_engine, func
from sqlalchemy.orm import sessionmaker

from pbs_monitor.database.models import Base, Job, JobState
from pbs_monitor.web.server import install_system_scope


def _factory(system):
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    seed = sessionmaker(bind=engine)()
    now = datetime.now(timezone.utc)
    for jid, sysname, owner in [("1.polaris-pbs-01", "polaris", "a"), ("2.polaris-pbs-01", "polaris", "b"),
                                ("1.aurora-pbs-0001", "aurora", "a")]:
        seed.add(Job(job_id=jid, system=sysname, owner=owner, state=JobState.FINISHED,
                     submit_time=now, nodes=1))
    seed.commit(); seed.close()
    factory = sessionmaker(bind=engine)
    install_system_scope(factory, system)
    return factory


def test_entity_column_and_aggregate_queries_are_scoped():
    db = _factory("polaris")()
    assert {j.job_id for j in db.query(Job).all()} == {"1.polaris-pbs-01", "2.polaris-pbs-01"}
    assert db.query(func.count(Job.job_id)).scalar() == 2
    assert sorted(o for (o,) in db.query(Job.owner).filter(Job.owner.isnot(None)).all()) == ["a", "b"]
    assert db.query(Job).with_entities(Job.job_id).count() == 2
    assert db.query(Job).filter(Job.job_id == "1.aurora-pbs-0001").first() is None


def test_other_system_sees_only_its_jobs():
    db = _factory("aurora")()
    assert [j.job_id for j in db.query(Job).all()] == ["1.aurora-pbs-0001"]


def test_no_scope_sees_everything():
    db = _factory(None)()
    assert db.query(func.count(Job.job_id)).scalar() == 3
