from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    database_url: str = "sqlite:///./taskqueue.db"
    ai_provider: str = "xai"
    xai_api_key: str | None = None
    groq_api_key: str | None = None
    ai_model: str = "grok-4.7"
    groq_model: str = "llama-3.3-70b-versatile"
    worker_id: str = "worker-local"
    poll_interval_seconds: float = 1
    lease_seconds: int = 60
    heartbeat_interval_seconds: int = 15
    max_payload_bytes: int = 262144
    cors_origins: str = "http://localhost:5173"

settings = Settings()
