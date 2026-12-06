"""Runtime settings. Every tunable comes from an environment variable so tests
and docker-compose can shrink leases/backoff without code changes."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore", env_ignore_empty=True)

    mongo_uri: str = "mongodb://localhost:27017/?replicaSet=rs0"
    mongo_db: str = "jobsched"

    # Leases (seconds). Heartbeat defaults to one third of the lease.
    lease_seconds: float = Field(30.0, gt=0)
    heartbeat_seconds: float | None = Field(None, gt=0)

    # Retry backoff: delay before attempt N+1 = min(cap, base * 2^(N-1)),
    # then scaled by a uniform random factor in [jitter_min, 1.0].
    backoff_base_seconds: float = Field(2.0, ge=0)
    backoff_cap_seconds: float = Field(300.0, ge=0)
    backoff_jitter_min: float = Field(0.5, ge=0, le=1)

    default_timeout_seconds: int = Field(300, ge=1)

    # Worker behaviour
    worker_id: str | None = None
    poll_min_seconds: float = Field(0.2, ge=0)
    poll_max_seconds: float = Field(1.0, ge=0)
    shutdown_grace_seconds: float = Field(20.0, ge=0)
    reap_batch: int = Field(20, ge=1)
    cron_interval_seconds: float = Field(1.0, gt=0)

    # API limits
    max_payload_bytes: int = 64 * 1024
    max_body_bytes: int = 16 * 1024 * 1024
    max_workflow_jobs: int = 500
    max_parents_per_job: int = 100
    max_schedules_per_tenant: int = 50

    @model_validator(mode="after")
    def _derive(self) -> Settings:
        if self.heartbeat_seconds is None:
            self.heartbeat_seconds = self.lease_seconds / 3
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError("heartbeat_seconds must be smaller than lease_seconds")
        if self.poll_max_seconds < self.poll_min_seconds:
            raise ValueError("poll_max_seconds must be >= poll_min_seconds")
        return self

    @property
    def lease_ms(self) -> int:
        return int(self.lease_seconds * 1000)

    @property
    def hb_interval(self) -> float:
        assert self.heartbeat_seconds is not None
        return self.heartbeat_seconds


@lru_cache
def get_settings() -> Settings:
    return Settings()
