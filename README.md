# Task Queue

A durable asynchronous task queue backend with a FastAPI API, PostgreSQL storage, lease-based workers, bounded retries, and automatic xAI Grok or Groq diagnosis for dead-letter jobs. Execution is **at least once**: handlers that cause external side effects must be idempotent.

## Start with Docker Compose

1. Copy `.env.example` to `.env`. For xAI Grok, set `XAI_API_KEY`; keep it out of Git. To use Groq instead, set `AI_PROVIDER=groq` and provide `GROQ_API_KEY`.
2. Run `docker compose up --build`.
3. Open API docs at http://127.0.0.1:8001/docs.
4. Readiness: http://127.0.0.1:8001/health/ready.

The API and worker create the initial schema on startup for local development. Alembic migrations are included; apply them explicitly with `docker compose run --rm api alembic upgrade head` when using a managed schema upgrade workflow.

## Submit a job

```sh
curl -X POST http://127.0.0.1:8001/api/v1/jobs -H 'Content-Type: application/json' -d '{"task_type":"echo","payload":{"message":"hello"},"idempotency_key":"demo-001"}'
```

Built-in handlers: `echo` and `sleep`. Inspect with `GET /api/v1/jobs/{job_id}`, list with `GET /api/v1/jobs`, and manually retry a dead letter with `POST /api/v1/jobs/{job_id}/retry`. Dead-letter errors are diagnosed automatically when an AI key is configured; `POST /api/v1/jobs/{job_id}/diagnose` can request or refresh a diagnosis manually.

After starting the stack, verify the API and worker with:

```sh
curl -fsS http://127.0.0.1:8001/health/ready
curl -fsS -X POST http://127.0.0.1:8001/api/v1/jobs -H 'Content-Type: application/json' -d '{"task_type":"echo","payload":{"message":"hello"}}'
curl -fsS 'http://127.0.0.1:8001/api/v1/jobs?limit=10'
```

## Local development and tests

Backend (Python 3.12+): `cd backend && python -m venv .venv && . .venv/bin/activate && pip install -e '.[dev]' && pytest` (PowerShell activation: `.venv\Scripts\Activate.ps1`). SQLite unit/API tests run without Docker or an AI key. For the real multi-worker Postgres race test, create a dedicated empty test database and run `TEST_DATABASE_URL=postgresql+psycopg://... pytest tests/test_postgres_concurrency.py` from the backend directory. Do not point the test URL at production data.

For two-person collaboration, keep shared schema and API contract changes on a reviewed branch. One person can own the API/domain/AI work; the collaborator can own worker resilience, concurrency/failure tests, and operational docs. Use small branches such as `feat/api-contract`, `feat/worker-recovery`, and `test/postgres-concurrency`, then require the other collaborator to review before merging.

## Ubuntu development and verification

Keep the Git checkout under the Ubuntu home directory, such as `~/projects/task-queue`, rather than under `/mnt/c`. From that checkout, run:

```bash
cp .env.example .env
nano .env                         # set XAI_API_KEY for Grok, or configure Groq
cd backend
python3 -m venv .venv
source .venv/bin/activate
pip install -e '.[dev]'
pytest -q
cd ..
docker compose up --build -d
curl -fsS http://127.0.0.1:8001/health/ready
```

The SQLite unit/API tests do not require Docker or an AI key. For real PostgreSQL row-locking coverage, with Docker Desktop WSL integration enabled, run `docker compose up -d db`, then from `backend` set `TEST_DATABASE_URL=postgresql+psycopg://taskqueue:taskqueue@localhost:5434/taskqueue` and run `pytest -q tests/test_postgres_concurrency.py`.

To push a project checkout to a private GitHub repo, first inspect the remote branch and preserve its history. Do not force-push. Never commit `.env`.

## Reliability and security

- Atomic PostgreSQL claims use `FOR UPDATE SKIP LOCKED`; leases recover abandoned jobs.
- Retry delays use bounded exponential backoff with jitter.
- `(queue_name, idempotency_key)` is unique when a key is supplied.
- Payloads are size-limited and CORS is configurable. Authentication and tenant isolation are not implemented; do not expose the API publicly before adding access control, TLS, secret management, retention, rate limits, and alerting.
- AI diagnosis uses xAI Grok by default and sends recorded error text to the selected provider. Keep secrets and personal data out of exception messages.
- Handlers are demo-safe. Register application handlers in `backend/src/taskqueue/worker/registry.py`.
