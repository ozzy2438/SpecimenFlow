"""Environment configuration. Secrets come from env / AWS Secrets Manager, never from source."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    specimenflow_env: str = "local"
    log_level: str = "INFO"

    postgres_host: str = "localhost"
    postgres_port: int = 55470
    postgres_user: str = "specimenflow"
    postgres_password: str = "specimenflow"
    postgres_db: str = "warehouse"

    data_dir: Path = Path("./data/raw")
    mimic_version: str = "2.2"
    mimic_base_url: str = "https://physionet.org/files/mimic-iv-demo/2.2/hosp"

    replay_mode: str = "local"  # local | kinesis
    replay_events_per_second: int = 200
    replay_limit: int | None = None

    aws_region: str = "ap-southeast-2"
    aws_profile: str | None = "default"
    s3_bucket: str = ""
    s3_stream_prefix: str = "stream/lab-events/"
    s3_quarantine_prefix: str = "quarantine/lab-events/"
    kinesis_stream: str = "specimenflow-lab-events"
    secret_arn: str = ""

    metabase_url: str = "http://localhost:3000"
    metabase_admin_email: str = "admin@specimenflow.local"
    metabase_admin_password: str = "SpecimenFlowAdmin1"
    # How the Metabase container reaches Postgres (Compose service name).
    # Host-run Metabase JAR: localhost + POSTGRES_PORT (55470).
    metabase_warehouse_host: str = "postgres"
    metabase_warehouse_port: int = 5432

    @property
    def dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def warehouse_url(self) -> str:
        return self.sqlalchemy_url

    @property
    def mimic_demo_dir(self) -> Path:
        return self.data_dir / "mimic-iv-demo" / self.mimic_version


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
