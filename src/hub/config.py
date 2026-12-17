from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="HUB_", env_file=".env", extra="ignore")

    database_url: str = "postgresql://hub:hub@localhost:5433/hub"
    kafka_bootstrap: str = "localhost:29092"
    topic: str = "events.v1"
    topic_partitions: int = 3

    relay_batch_size: int = 100
    relay_poll_interval_s: float = 0.2

    consumer_name: str = "entity-sync"
    consumer_max_records: int = 100


@lru_cache
def get_settings() -> Settings:
    return Settings()
