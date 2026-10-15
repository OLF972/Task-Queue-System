import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4
from fastapi import FastAPI, Depends, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from taskqueue.config import settings
from taskqueue.db import SessionLocal, init_db, engine
from taskqueue.adapters.postgres.models import Job, JobStatus
from taskqueue.application.queue import metrics
from taskqueue.domain.transitions import ensure_transition
from taskqueue.api.schemas import JobCreate, JobRead, JobPage
from taskqueue.ai.classifier import diagnose

@asynccontextmanager
async def lifespan(app):
    init_db()
    yield
    engine.dispose()

app = FastAPI(title="Task Queue API", version="0.1.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=[x.strip() for x in settings.cors_origins.split(",") if x.strip()], allow_credentials=False, allow_methods=["GET", "POST"], allow_headers=["Content-Type", "X-Trace-ID"])

def get_db():
    db = SessionLocal()
    try: yield db
    finally: db.close()

@app.middleware("http")
async def trace_id(request: Request, call_next):
    request.state.trace_id = request.headers.get("X-Trace-ID") or str(uuid4())
    response = await call_next(request)
    response.headers["X-Trace-ID"] = request.state.trace_id
    return response

@app.get("/health")
def health(): return {"status": "ok"}

@app.get("/health/ready")
def readiness(db: Session = Depends(get_db)):
    try:
        db.execute(select(1))
        return {"status": "ready", "database": "ok"}
    except Exception as exc: raise HTTPException(503, "database unavailable") from exc

@app.post("/api/v1/jobs", response_model=JobRead, status_code=201)
def create_job(data: JobCreate, request: Request, db: Session = Depends(get_db)):
    if len(json.dumps(data.payload).encode()) > settings.max_payload_bytes: raise HTTPException(413, "payload too large")
    job = Job(task_type=data.task_type, payload=data.payload, queue_name=data.queue_name, max_attempts=data.max_attempts, priority=data.priority, scheduled_at=data.scheduled_at, idempotency_key=data.idempotency_key, trace_id=request.state.trace_id)
    db.add(job)
    try:
        db.commit(); db.refresh(job)
    except IntegrityError:
        db.rollback()
        if data.idempotency_key:
            existing = db.scalar(select(Job).where(Job.queue_name == data.queue_name, Job.idempotency_key == data.idempotency_key))
            if existing: return existing
        raise HTTPException(409, "job conflicts with an existing record")
    return job

@app.get("/api/v1/jobs", response_model=JobPage)
def list_jobs(status: JobStatus | None = None, queue_name: str | None = None, task_type: str | None = None, limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0), db: Session = Depends(get_db)):
    stmt = select(Job)
    if status: stmt = stmt.where(Job.status == status)
    if queue_name: stmt = stmt.where(Job.queue_name == queue_name)
    if task_type: stmt = stmt.where(Job.task_type == task_type)
    return {"items": db.scalars(stmt.order_by(Job.created_at.desc()).offset(offset).limit(limit)).all(), "limit": limit, "offset": offset}

@app.get("/api/v1/jobs/{job_id}", response_model=JobRead)
def get_job(job_id: str, db: Session = Depends(get_db)):
    job = db.get(Job, job_id)
    if not job: raise HTTPException(404, "job not found")
    return job

@app.post("/api/v1/jobs/{job_id}/retry", response_model=JobRead)
def retry_job(job_id: str, db: Session = Depends(get_db)):
    job = db.get(Job, job_id)
    if not job: raise HTTPException(404, "job not found")
    if job.status not in {JobStatus.DEAD_LETTER, JobStatus.RETRY_WAIT}: raise HTTPException(409, "only failed jobs can be retried")
    ensure_transition(job.status, JobStatus.QUEUED)
    job.status = JobStatus.QUEUED; job.attempt_count = 0; job.scheduled_at = datetime.now(timezone.utc)
    job.finished_at = None; job.last_error = None; job.ai_diagnostic = None
    db.commit(); db.refresh(job)
    return job

@app.post("/api/v1/jobs/{job_id}/diagnose")
def diagnose_job(job_id: str, db: Session = Depends(get_db)):
    job = db.get(Job, job_id)
    if not job: raise HTTPException(404, "job not found")
    if not job.last_error: raise HTTPException(409, "job has no recorded error")
    try:
        job.ai_diagnostic = diagnose(job.last_error)
        db.commit()
        return job.ai_diagnostic
    except RuntimeError as exc: raise HTTPException(503, str(exc)) from exc
    except Exception as exc: raise HTTPException(502, "AI diagnostic provider request failed") from exc

@app.get("/api/v1/metrics")
def get_metrics(db: Session = Depends(get_db)): return metrics(db)

@app.websocket("/ws/metrics")
async def metrics_socket(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            with SessionLocal() as db: data = metrics(db)
            await ws.send_json(data)
            await asyncio.sleep(2)
    except WebSocketDisconnect: return
