from datetime import datetime, timezone, timedelta
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from fastapi.testclient import TestClient
from taskqueue.adapters.postgres.models import Base, Job, JobStatus
from taskqueue.application.queue import claim, finish, heartbeat, recover_expired, promote_due_retries
from taskqueue.domain.transitions import ensure_transition

engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(engine)
TestSession = sessionmaker(engine, expire_on_commit=False)

def setup_function():
    Base.metadata.drop_all(engine); Base.metadata.create_all(engine)

def test_claim_is_exclusive_and_finishes():
    with TestSession() as db:
        job = Job(task_type="echo", payload={"x": 1}); db.add(job); db.commit(); jid = job.id
        claimed = claim(db, "worker-1", 30)
        assert claimed.id == jid and claimed.attempt_count == 1
        assert claim(db, "worker-2", 30) is None
        assert finish(db, jid, "worker-1", result={"ok": True})
        assert db.get(Job, jid).status == JobStatus.SUCCEEDED

def test_attempt_limit_moves_failure_to_dead_letter():
    with TestSession() as db:
        job = Job(task_type="broken", payload={}, max_attempts=1); db.add(job); db.commit(); jid = job.id
        claim(db, "w", 30); finish(db, jid, "w", error="failure")
        assert db.get(Job, jid).status == JobStatus.DEAD_LETTER

def test_retry_wait_is_promoted_when_due():
    with TestSession() as db:
        job = Job(task_type="broken", payload={}, max_attempts=3); db.add(job); db.commit(); jid = job.id
        claim(db, "w", 30); finish(db, jid, "w", error="temporary")
        retry = db.get(Job, jid); retry.scheduled_at = datetime.now(timezone.utc) - timedelta(seconds=1); db.commit()
        promote_due_retries(db)
        assert retry.status == JobStatus.QUEUED

def test_worker_owner_fences_completion():
    with TestSession() as db:
        job = Job(task_type="echo", payload={}); db.add(job); db.commit(); jid = job.id; claim(db, "worker-a", 30)
        assert not finish(db, jid, "worker-b", result={"wrong": True})
        assert db.get(Job, jid).status == JobStatus.RUNNING

def test_expired_lease_recovers_job():
    with TestSession() as db:
        job = Job(task_type="echo", payload={}, max_attempts=3); db.add(job); db.commit()
        claimed = claim(db, "w", 30); claimed.locked_until = datetime.now(timezone.utc) - timedelta(seconds=1); db.commit()
        assert recover_expired(db) == 1
        assert db.get(Job, claimed.id).status == JobStatus.QUEUED

def test_only_current_owner_can_heartbeat():
    with TestSession() as db:
        job = Job(task_type="echo", payload={}); db.add(job); db.commit(); jid = job.id; claim(db, "w", 10)
        assert not heartbeat(db, jid, "other", 10)
        assert heartbeat(db, jid, "w", 10)

def test_state_transitions_reject_invalid_move():
    ensure_transition(JobStatus.RUNNING, JobStatus.SUCCEEDED)
    try: ensure_transition(JobStatus.SUCCEEDED, JobStatus.RUNNING)
    except ValueError: pass
    else: raise AssertionError("invalid transition was accepted")

def test_api_create_idempotency_get_and_list(monkeypatch):
    import taskqueue.api.main as api
    original_session = api.SessionLocal
    original_init = api.init_db
    api.SessionLocal = TestSession
    api.init_db = lambda: None
    try:
        with TestClient(api.app) as client:
            body = {"task_type": "echo", "payload": {"hello": "world"}, "idempotency_key": "same"}
            first = client.post("/api/v1/jobs", json=body); second = client.post("/api/v1/jobs", json=body)
            assert first.status_code == 201 and second.status_code == 201
            assert first.json()["id"] == second.json()["id"]
            assert client.get("/api/v1/jobs/" + first.json()["id"]).status_code == 200
            assert len(client.get("/api/v1/jobs").json()["items"]) == 1
            assert client.get("/health").json()["status"] == "ok"
    finally:
        api.SessionLocal = original_session
        api.init_db = original_init

def test_diagnosis_without_key_is_clear(monkeypatch):
    from taskqueue.ai.classifier import diagnose
    import taskqueue.ai.classifier as classifier
    monkeypatch.setattr(classifier.settings, "ai_provider", "xai")
    monkeypatch.setattr(classifier.settings, "xai_api_key", None)
    try: diagnose("sample error")
    except RuntimeError as exc: assert "XAI_API_KEY" in str(exc)
    else: raise AssertionError("missing key should fail clearly")

def test_ai_diagnostic_uses_configured_xai_client(monkeypatch):
    import taskqueue.ai.classifier as classifier
    class Message: content = '{"error_category":"INVALID_INPUT","explanation":"Bad value","recommendation":"Correct the payload"}'
    class Choice: message = Message()
    class Response: choices = [Choice()]
    class Completions:
        def create(self, **kwargs):
            assert kwargs["model"] == "grok-test"
            assert kwargs["response_format"] == {"type": "json_object"}
            return Response()
    class Chat: completions = Completions()
    class FakeClient:
        def __init__(self, **kwargs):
            assert kwargs["api_key"] == "test-key"
            assert kwargs["base_url"] == "https://api.x.ai/v1"
            self.chat = Chat()
    monkeypatch.setattr(classifier, "OpenAI", FakeClient)
    monkeypatch.setattr(classifier.settings, "ai_provider", "xai")
    monkeypatch.setattr(classifier.settings, "xai_api_key", "test-key")
    monkeypatch.setattr(classifier.settings, "ai_model", "grok-test")
    assert classifier.diagnose("ValueError: bad input") == {"error_category": "INVALID_INPUT", "explanation": "Bad value", "recommendation": "Correct the payload"}

def test_dead_letter_gets_automatic_diagnostic(monkeypatch):
    import taskqueue.worker.runner as runner
    with TestSession() as db:
        job = Job(task_type="broken", payload={}, status=JobStatus.DEAD_LETTER, last_error="ValueError: bad")
        db.add(job); db.commit(); job_id = job.id
    monkeypatch.setattr(runner, "SessionLocal", TestSession)
    monkeypatch.setattr(runner, "diagnose", lambda error: {"error_category": "INVALID_INPUT", "explanation": "Bad value", "recommendation": "Fix payload"})
    assert runner._diagnose_dead_letter(job_id)
    with TestSession() as db:
        assert db.get(Job, job_id).ai_diagnostic["error_category"] == "INVALID_INPUT"

def test_api_payload_limit_and_trace_header(monkeypatch):
    import taskqueue.api.main as api
    original_session, original_init = api.SessionLocal, api.init_db
    monkeypatch.setattr(api.settings, "max_payload_bytes", 3)
    api.SessionLocal = TestSession; api.init_db = lambda: None
    try:
        with TestClient(api.app) as client:
            response = client.post("/api/v1/jobs", headers={"X-Trace-ID": "trace-test"}, json={"task_type": "echo", "payload": {"text": "too large"}})
            assert response.status_code == 413
            assert response.headers["X-Trace-ID"] == "trace-test"
    finally:
        api.SessionLocal, api.init_db = original_session, original_init

def test_api_manual_retry_and_diagnose(monkeypatch):
    import taskqueue.api.main as api
    original_session, original_init = api.SessionLocal, api.init_db
    api.SessionLocal = TestSession; api.init_db = lambda: None
    with TestSession() as db:
        retry_job = Job(task_type="echo", payload={}, status=JobStatus.DEAD_LETTER, last_error="failed")
        diagnose_job = Job(task_type="echo", payload={}, status=JobStatus.DEAD_LETTER, last_error="ValueError: bad")
        db.add_all([retry_job, diagnose_job]); db.commit()
        retry_id, diagnose_id = retry_job.id, diagnose_job.id
    monkeypatch.setattr(api, "diagnose", lambda error: {"error_category": "INVALID_INPUT", "explanation": "Invalid input", "recommendation": "Fix it"})
    try:
        with TestClient(api.app) as client:
            retried = client.post(f"/api/v1/jobs/{retry_id}/retry")
            diagnosed = client.post(f"/api/v1/jobs/{diagnose_id}/diagnose")
            assert retried.status_code == 200 and retried.json()["status"] == "QUEUED"
            assert diagnosed.status_code == 200 and diagnosed.json()["error_category"] == "INVALID_INPUT"
    finally:
        api.SessionLocal, api.init_db = original_session, original_init
