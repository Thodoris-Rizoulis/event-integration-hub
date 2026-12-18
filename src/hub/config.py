from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="HUB_", env_file=".env", extra="ignore")

    metrics_port: int = 9100  # /metrics for relay, consumer, pollers (the ingest serves it on its own port)
    database_url: str = "postgresql://hub:hub@localhost:5433/hub"
    kafka_bootstrap: str = "localhost:29092"
    topic: str = "events.v1"
    topic_partitions: int = 3

    # Relay: batch size adapts between min and max (doubles while batches come back full, see relay.py)
    relay_batch_min: int = 20
    relay_batch_max: int = 500
    relay_target_publish_s: float = 1.0  # a batch slower than this halves the next one
    relay_poll_interval_s: float = 0.2

    consumer_name: str = "entity-sync"
    consumer_max_records: int = 100
    # Per-partition in-process queue: pause() the partition at this many queued records, resume() at half
    consumer_queue_size: int = 50
    consumer_commit_interval_s: float = 1.0
    consumer_shutdown_grace_s: float = 10.0

    # Backpressure on the outbox (ingest answers 503, pollers wait) when either limit is passed
    outbox_max_backlog: int = 5000  # unpublished rows
    outbox_max_age_s: float = 30.0  # age of the oldest unpublished row
    outbox_lag_refresh_s: float = 1.0  # how long a lag reading is reused
    ingest_retry_after_s: int = 5

    # Retries (consumer)
    retry_in_place_attempts: int = 3
    retry_in_place_base_s: float = 0.2
    retry_max_redeliveries: int = 3
    retry_base_s: float = 2.0
    retry_max_delay_s: float = 60.0

    # Downstream ERP; empty = no downstream call
    erp_url: str = ""
    erp_timeout_s: float = 5.0

    # Pollers (empty url = poller off)
    gmail_url: str = ""
    gmail_user: str = "me"
    gmail_poll_interval_s: float = 2.0
    gmail_page_size: int = 100
    gmail_fetch_concurrency: int = 8  # parallel messages.get calls
    erp_poll_interval_s: float = 2.0
    erp_poll_page_size: int = 100
    poller_initial_sync_max: int = 500  # messages taken on a full (re)sync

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
