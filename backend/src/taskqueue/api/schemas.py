from datetime import datetime
from typing import Any
from pydantic import BaseModel, Field, ConfigDict
from taskqueue.adapters.postgres.models import JobStatus

class JobCreate(BaseModel):
    task_type: str = Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_.-]+$")
    payload: dict[str, Any]
    queue_name: str = Field(default="default", min_length=1, max_length=100)
    max_attempts: int = Field(default=3, ge=1, le=20)
    priority: int = Field(default=0, ge=-100, le=100)
    scheduled_at: datetime | None = None
    idempotency_key: str | None = Field(default=None, max_length=255)

class JobRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str; queue_name: str; task_type: str; status: JobStatus; payload: dict; result: dict | None
    last_error: str | None; ai_diagnostic: dict | None; priority: int; attempt_count: int; max_attempts: int
    idempotency_key: str | None; trace_id: str | None; created_at: datetime; scheduled_at: datetime
    started_at: datetime | None; finished_at: datetime | None; updated_at: datetime

class JobPage(BaseModel):
    items: list[JobRead]
    limit: int
    offset: int
