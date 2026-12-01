from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://streamflow:streamflow@postgres:5432/streamflow"
    redis_url: str = "redis://redis:6379/0"
    log_level: str = "INFO"
    log_json: bool = True
    max_batch_size: int = 1000
    max_csv_bytes: int = 10_485_760
    upload_dir: str = "/data/uploads"
    idempotency_ttl_seconds: int = 86400
    job_state_ttl_seconds: int = 86400
    worker_chunk_size: int = 500
    max_attempts: int = 5
    retry_base_seconds: int = 2
    retry_max_seconds: int = 60
    stuck_job_seconds: int = 300


@lru_cache
def get_settings() -> Settings:
    return Settings()
