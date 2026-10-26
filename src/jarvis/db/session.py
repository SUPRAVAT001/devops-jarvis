import os

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


DATABASE_URL = os.getenv(
    "JARVIS_DATABASE_URL",
    "postgresql+psycopg://jarvis:jarvis@localhost:5432/jarvis",
)

engine_kwargs = {
    "pool_pre_ping": True,
}

if "sqlite" not in DATABASE_URL:
    engine_kwargs.update(
        {
            "pool_size": int(os.getenv("JARVIS_DB_POOL_SIZE", "10")),
            "max_overflow": int(os.getenv("JARVIS_DB_MAX_OVERFLOW", "20")),
            "pool_timeout": int(os.getenv("JARVIS_DB_POOL_TIMEOUT", "30")),
            "pool_recycle": int(os.getenv("JARVIS_DB_POOL_RECYCLE", "1800")),
        }
    )

engine = create_engine(
    DATABASE_URL,
    **engine_kwargs,
)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
)

get_session = SessionLocal


def check_db_connectivity() -> bool:
    """Validate database connectivity by issuing a fast ping query."""
    try:
        from sqlalchemy import text
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False
