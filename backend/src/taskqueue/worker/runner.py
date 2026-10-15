import logging
import signal
import threading
import time
from uuid import uuid4
from taskqueue.config import settings
from taskqueue.db import SessionLocal, init_db
from taskqueue.application.queue import claim, finish, heartbeat, promote_due_retries, recover_expired
from taskqueue.worker.registry import HANDLERS
from taskqueue.adapters.postgres.models import Job, JobStatus
from taskqueue.ai.classifier import diagnose

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
stop = threading.Event()
if settings.worker_id == "worker-local": settings.worker_id = f"worker-{uuid4().hex[:10]}"

def _keep_lease(job_id: str, finished: threading.Event):
    while not finished.wait(settings.heartbeat_interval_seconds):
        try:
            with SessionLocal() as db:
                if not heartbeat(db, job_id, settings.worker_id, settings.lease_seconds): return
        except Exception: logging.exception("heartbeat failed job_id=%s", job_id)

def _diagnose_dead_letter(job_id: str):
    with SessionLocal() as db:
        job = db.get(Job, job_id)
        error_text = job.last_error if job and job.status == JobStatus.DEAD_LETTER else None
    if not error_text: return False
    try:
        diagnostic = diagnose(error_text)
    except Exception:
        logging.exception("automatic AI diagnosis failed job_id=%s", job_id)
        return False
    with SessionLocal() as db:
        job = db.get(Job, job_id)
        if not job or job.status != JobStatus.DEAD_LETTER: return False
        job.ai_diagnostic = diagnostic
        db.commit()
    return True

def run_once():
    with SessionLocal() as db:
        promote_due_retries(db); recover_expired(db)
        job = claim(db, settings.worker_id, settings.lease_seconds)
        if not job: return False
        job_id, task_type, payload = job.id, job.task_type, job.payload
    finished = threading.Event()
    heartbeat_thread = threading.Thread(target=_keep_lease, args=(job_id, finished), daemon=True)
    heartbeat_thread.start()
    try:
        handler = HANDLERS.get(task_type)
        if not handler: raise ValueError(f"No handler registered for task type: {task_type}")
        result = handler(payload)
        with SessionLocal() as db: finish(db, job_id, settings.worker_id, result=result)
    except Exception as exc:
        logging.exception("job failed id=%s", job_id)
        with SessionLocal() as db: finish(db, job_id, settings.worker_id, error=f"{type(exc).__name__}: {exc}")
        _diagnose_dead_letter(job_id)
    finally:
        finished.set(); heartbeat_thread.join(timeout=2)
    return True

def main():
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    init_db(); logging.info("worker started id=%s", settings.worker_id)
    while not stop.is_set():
        try:
            if not run_once(): stop.wait(settings.poll_interval_seconds)
        except Exception:
            logging.exception("worker loop error")
            stop.wait(settings.poll_interval_seconds)
    logging.info("worker stopped")

if __name__ == "__main__": main()
