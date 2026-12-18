"""Prometheus metrics for every service (one registry per process; each service exposes the ones it updates).

The ingest serves them on its own port at /metrics; relay, consumer and pollers start a small HTTP server on
HUB_METRICS_PORT (default 9100). Histograms that matter for debugging carry the trace id as an exemplar
(OpenMetrics), so Grafana can jump from a slow bucket to the trace in Jaeger.
"""

import logging

from opentelemetry import trace
from prometheus_client import Counter, Gauge, Histogram, start_http_server

log = logging.getLogger(__name__)

# Latency buckets from 5 ms to 60 s (end to end includes retries with backoff).
_LATENCY = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)

# --- ingest -----------------------------------------------------------------------------------------------------
WEBHOOKS = Counter(
    "hub_webhooks", "Webhook requests by source and outcome "
    "(accepted, duplicate, invalid_signature, invalid, unknown_source, shed)", ["source", "outcome"])
INGEST_SECONDS = Histogram("hub_ingest_request_seconds", "Webhook handling time (verify + store)", ["source"],
                           buckets=_LATENCY)

# --- outbox / relay ---------------------------------------------------------------------------------------------
OUTBOX_BACKLOG = Gauge("hub_outbox_backlog", "Unpublished outbox rows")
OUTBOX_OLDEST_AGE = Gauge("hub_outbox_oldest_age_seconds", "Age of the oldest unpublished outbox row")
RELAY_PUBLISHED = Counter("hub_relay_published", "Outbox rows published to Kafka")
RELAY_FAILURES = Counter("hub_relay_publish_failures", "Failed publish batches (rolled back, retried)")
RELAY_BATCH_SIZE = Gauge("hub_relay_batch_size", "Current adaptive relay batch size")
RELAY_PUBLISH_SECONDS = Histogram("hub_relay_publish_seconds", "Time to publish one batch and get all acks",
                                  buckets=_LATENCY)
OUTBOX_DELAY = Histogram("hub_outbox_publish_delay_seconds", "Time an event waited in the outbox before publish",
                         buckets=_LATENCY)

# --- consumer ---------------------------------------------------------------------------------------------------
CONSUMED = Counter("hub_consumer_events", "Records handled by outcome (applied, duplicate, retry, dlq)",
                   ["topic", "outcome"])
PROCESS_SECONDS = Histogram("hub_consumer_process_seconds", "Time to handle one record (incl. in-place retries)",
                            ["topic"], buckets=_LATENCY)
END_TO_END = Histogram("hub_end_to_end_seconds", "Event received (webhook/poll) -> applied by the consumer",
                       ["source"], buckets=_LATENCY)
IN_PLACE_RETRIES = Counter("hub_consumer_in_place_retries", "In-place retries after a transient failure")
DLQ = Counter("hub_dlq_messages", "Messages sent to the dead-letter topic", ["error_type"])
INFRA_ERRORS = Counter("hub_consumer_infra_errors", "Infrastructure errors (partition rewound)", ["topic"])
CONSUMER_LAG = Gauge("hub_consumer_lag", "High watermark - next offset to handle", ["topic", "partition"])
QUEUE_DEPTH = Gauge("hub_consumer_queue_depth", "Records waiting in the partition's in-process queue",
                    ["topic", "partition"])
PAUSED = Gauge("hub_consumer_paused", "1 while the partition is paused (backpressure)", ["topic", "partition"])
PAUSES = Counter("hub_consumer_pauses", "Times a partition was paused", ["topic"])

# --- downstream ERP ---------------------------------------------------------------------------------------------
ERP_SECONDS = Histogram("hub_erp_request_seconds", "ERP calls by outcome (ok, transient, permanent)", ["outcome"],
                        buckets=_LATENCY)

# --- pollers ----------------------------------------------------------------------------------------------------
POLLS = Counter("hub_poller_polls", "Poll cycles by outcome (ok, error, conflict, skipped_backpressure)",
                ["poller", "outcome"])
POLLED_EVENTS = Counter("hub_poller_events", "New events recorded by a poller", ["poller"])
POLLER_LAST_SUCCESS = Gauge("hub_poller_last_success_timestamp_seconds", "Unix time of the last good poll",
                            ["poller"])


def exemplar() -> dict[str, str] | None:
    """{'trace_id': ...} for the current span, or None when tracing is off."""
    ctx = trace.get_current_span().get_span_context()
    return {"trace_id": format(ctx.trace_id, "032x")} if ctx.is_valid else None


def serve(port: int) -> None:
    """Expose /metrics on `port` (relay, consumer, pollers). 0 = don't."""
    if port:
        start_http_server(port)
        log.info("metrics on :%d/metrics", port)
