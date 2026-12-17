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

    # Retries (consumer)
    retry_in_place_attempts: int = 3
    retry_in_place_base_s: float = 0.2
    retry_max_redeliveries: int = 3
    retry_base_s: float = 2.0
    retry_max_delay_s: float = 60.0

    # Downstream ERP; empty = no downstream call
    erp_url: str = ""
    erp_timeout_s: float = 5.0

    # Webhook signatures
    stripe_webhook_secret: str = ""
    generic_webhook_secret: str = ""
    require_signatures: bool = True
    signature_tolerance_s: int = 300

    @property
    def retry_topic(self) -> str:
        return f"{self.topic}.retry"

    @property
    def dlq_topic(self) -> str:
        return f"{self.topic}.dlq"

    @property
    def webhook_secrets(self) -> dict[str, str]:
        return {"stripe": self.stripe_webhook_secret, "generic": self.generic_webhook_secret}


@lru_cache
def get_settings() -> Settings:
    return Settings()
