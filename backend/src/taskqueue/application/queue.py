import random
from datetime import datetime, timedelta, timezone
from sqlalchemy import select, update, func
from sqlalchemy.orm import Session
from taskqueue.adapters.postgres.models import Job, JobStatus
from taskqueue.domain.transitions import ensure_transition

def enqueue(db: Session, **kwargs) -> Job:
    job = Job(**kwargs)
    db.add(job); db.commit(); db.refresh(job)
    return job

def claim(db: Session, worker_id: str, lease_seconds: int, queue_name: str | None = None) -> Job | None:
    now = datetime.now(timezone.utc)
    stmt = select(Job).where(Job.status == JobStatus.QUEUED, Job.scheduled_at <= now)
    if queue_name: stmt = stmt.where(Job.queue_name == queue_name)
    job = db.scalar(stmt.order_by(Job.priority.desc(), Job.scheduled_at, Job.created_at).limit(1).with_for_update(skip_locked=True))
    if job is None: return None
    ensure_transition(job.status, JobStatus.RUNNING)
    job.status = JobStatus.RUNNING; job.locked_by = worker_id
    job.locked_until = now + timedelta(seconds=lease_seconds); job.heartbeat_at = now
    job.started_at = now; job.attempt_count += 1
    db.commit(); db.refresh(job)
    return job

def heartbeat(db: Session, job_id: str, worker_id: str, lease_seconds: int) -> bool:
    now = datetime.now(timezone.utc)
    result = db.execute(update(Job).where(Job.id == job_id, Job.status == JobStatus.RUNNING, Job.locked_by == worker_id).values(heartbeat_at=now, locked_until=now + timedelta(seconds=lease_seconds)))
    db.commit()
    return result.rowcount == 1

def finish(db: Session, job_id: str, worker_id: str, result: dict | None = None, error: str | None = None):
    job = db.get(Job, job_id)
    if not job or job.status != JobStatus.RUNNING or job.locked_by != worker_id: return False
    now = datetime.now(timezone.utc); job.locked_by = None; job.locked_until = None; job.heartbeat_at = now
    if error is None:
        ensure_transition(job.status, JobStatus.SUCCEEDED)
        job.status = JobStatus.SUCCEEDED; job.result = result or {}; job.finished_at = now
    else:
        job.last_error = error[:12000]
        if job.attempt_count < job.max_attempts:
            ensure_transition(job.status, JobStatus.RETRY_WAIT); job.status = JobStatus.RETRY_WAIT
            delay = min(300, 2 ** max(0, job.attempt_count - 1)) * random.uniform(.8, 1.2)
            job.scheduled_at = now + timedelta(seconds=delay)
        else:
            ensure_transition(job.status, JobStatus.DEAD_LETTER)
            job.status = JobStatus.DEAD_LETTER; job.finished_at = now
    db.commit()
    return True

def promote_due_retries(db: Session):
    now = datetime.now(timezone.utc)
    jobs = db.scalars(select(Job).where(Job.status == JobStatus.RETRY_WAIT, Job.scheduled_at <= now)).all()
    for job in jobs:
        ensure_transition(job.status, JobStatus.QUEUED)
        job.status = JobStatus.QUEUED
    db.commit()

def recover_expired(db: Session):
    now = datetime.now(timezone.utc)
    jobs = db.scalars(select(Job).where(Job.status == JobStatus.RUNNING, Job.locked_until < now)).all()
    for job in jobs:
        job.locked_by = None; job.locked_until = None
        if job.attempt_count < job.max_attempts:
            ensure_transition(job.status, JobStatus.QUEUED)
            job.status = JobStatus.QUEUED; job.scheduled_at = now
        else:
            ensure_transition(job.status, JobStatus.DEAD_LETTER)
            job.status = JobStatus.DEAD_LETTER; job.finished_at = now; job.last_error = job.last_error or "Worker lease expired"
    db.commit()
    return len(jobs)

def metrics(db: Session):
    rows = db.execute(select(Job.status, func.count()).group_by(Job.status)).all()
    counts = {status.value: count for status, count in rows}
    return {"counts": counts, "queue_depth": counts.get("QUEUED", 0) + counts.get("RETRY_WAIT", 0), "active": counts.get("RUNNING", 0), "total": sum(counts.values())}
