"""Race test against a dedicated PostgreSQL test database (never production)."""
import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4
import pytest
from sqlalchemy import create_engine, delete
from sqlalchemy.orm import sessionmaker
from taskqueue.adapters.postgres.models import Base, Job
from taskqueue.application.queue import claim

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not TEST_DATABASE_URL, reason="set TEST_DATABASE_URL to run real PostgreSQL concurrency tests")

def test_parallel_workers_claim_distinct_jobs():
    engine = create_engine(TEST_DATABASE_URL, pool_size=10, max_overflow=0)
    Base.metadata.create_all(engine)
    Sessions = sessionmaker(engine, expire_on_commit=False)
    queue_name = f"concurrency-test-{uuid4()}"
    try:
        with Sessions() as db:
            db.add_all([Job(queue_name=queue_name, task_type="echo", payload={"n": i}) for i in range(8)])
            db.commit()

        def claim_one(worker_no):
            with Sessions() as db:
                job = claim(db, f"test-worker-{worker_no}", 30, queue_name=queue_name)
                return job.id if job else None

        with ThreadPoolExecutor(max_workers=8) as pool:
            claimed = list(pool.map(claim_one, range(8)))
        assert len(claimed) == 8
        assert None not in claimed
        assert len(set(claimed)) == 8
    finally:
        with Sessions() as db:
            db.execute(delete(Job).where(Job.queue_name == queue_name)); db.commit()
        engine.dispose()
