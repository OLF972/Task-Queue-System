from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from taskqueue.config import settings

engine_kwargs = {"pool_pre_ping": True}
if settings.database_url.startswith("sqlite"):
    engine_kwargs["connect_args"] = {"check_same_thread": False}
engine = create_engine(settings.database_url, **engine_kwargs)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)

def init_db():
    from taskqueue.adapters.postgres.models import Base
    Base.metadata.create_all(engine)
