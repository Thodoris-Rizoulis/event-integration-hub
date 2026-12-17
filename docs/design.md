# Design

Agreed with Teo on 2026-12-17. Scope source: the idea card (`freelance/growth/ideas/event-integration-hub.md`).

## Goal

Receive events from external systems (Stripe webhooks, a Gmail poller, an ERP mock), normalize them into one
event envelope, and deliver them to consumers that sync data, with **zero loss** and **zero double processing**,
fully observable, running on Kubernetes.

## Architecture

```
 Stripe / ERP / generic          (later: Gmail + ERP pollers)
        │ HTTP POST /webhooks/{source}
        ▼
 ┌──────────────┐   one DB transaction   ┌─────────────────────────────┐
 │ ingest       │ ─────────────────────▶ │ PostgreSQL                   │
 │ FastAPI,async│  inbound_webhooks +    │  inbound_webhooks (raw)      │
 └──────────────┘  outbox row            │  outbox (normalized events)  │
                                         │  processed_events (dedup)    │
 ┌──────────────┐  SELECT … FOR UPDATE   │  entity_state (projection)   │
 │ relay        │ ◀── SKIP LOCKED ────── │                              │
 │ asyncio      │ ── mark published ───▶ │                              │
 └──────┬───────┘                        └──────────────▲──────────────┘
        │ produce (acks=all, idempotent producer)       │ one DB transaction:
        ▼                                               │ dedup row + side effect
 ┌──────────────┐  consumer group, manual commit ┌──────┴───────┐
 │ Kafka        │ ─────────────────────────────▶ │ consumer      │
 │ topic events.v1, key = source|subject         │ asyncio       │
 └──────────────┘                                └──────────────┘

 Traces: ingest → relay → consumer share one trace (W3C traceparent stored in the outbox row,
 copied into Kafka headers). Exported over OTLP to Jaeger (later: OTel Collector → Tempo/Jaeger).
```

All three services are one Python package (`hub`) and one Docker image with different commands.

## Decisions

| Topic | Decision | Why |
|---|---|---|
| Language | Python 3.12 + asyncio | Closes the asyncio gap. |
| Broker | **Kafka** (apache/kafka, KRaft, single node in compose), client `aiokafka` | Most requested in job ads; consumer groups, partitions, replay by offset. NATS JetStream is lighter on the VPS but a weaker market signal. |
| Outbox → broker | **Python polling relay** with `FOR UPDATE SKIP LOCKED` | Our own code (asyncio, batching, backpressure), safe with several replicas. Debezium/CDC is more config than code and much heavier. |
| DB access | `asyncpg`, plain SQL | No ORM magic; the SQL is the point of the project. |
| Schema migrations | `src/hub/schema.sql` (idempotent DDL), applied by a one-shot `migrate` service | Enough for now; move to Alembic if the schema starts changing. |
| Tracing | OpenTelemetry SDK, OTLP/HTTP exporter, Jaeger v2 in compose | Prometheus + Grafana come in milestone 4. |

## Event envelope (v1)

```json
{
  "event_id": "uuid5(NAMESPACE, source + ':' + idempotency_key)",
  "source": "stripe",
  "type": "customer.updated",
  "subject": "customer:cus_123",
  "idempotency_key": "evt_1Q...",
  "occurred_at": "2026-12-17T10:00:00Z",
  "received_at": "2026-12-17T10:00:01Z",
  "schema_version": 1,
  "data": { "...": "source object, as sent" }
}
```

- `event_id` is **deterministic**: the same upstream event always gets the same id, in every service.
- `idempotency_key` is the upstream id (Stripe `evt_…`), or the `Idempotency-Key` header for generic sources.
- `subject` is the entity the event is about. Kafka key = `source|subject`, so events for one entity stay in order
  on one partition.
- Each source has a small normalizer (`hub/events.py`) that turns its payload into this envelope.

## Zero loss: transactional outbox

1. **Ingest** validates and normalizes the webhook, then in **one transaction** writes the raw request
   (`inbound_webhooks`) and the normalized event (`outbox`). Only after the commit does it answer 2xx.
   If the DB write fails, the sender gets 5xx and retries (Stripe retries for days). No dual write to Kafka
   from the request path.
2. **Relay** loops: in a transaction, `SELECT … WHERE published_at IS NULL ORDER BY created_at LIMIT n
   FOR UPDATE SKIP LOCKED`, produces the batch to Kafka (`acks=all`, idempotent producer), waits for every ack,
   sets `published_at`, commits. If Kafka fails, the transaction rolls back and the rows are tried again with
   backoff. If the relay dies after Kafka acked but before the commit, the batch is published **again**:
   delivery is at-least-once by design, and the consumer handles the duplicates.
3. Several relay replicas can run: `SKIP LOCKED` gives each a different batch.

## Zero double processing: idempotency at two levels

1. **Ingest**: `outbox.event_id` is the primary key and `(source, idempotency_key)` is unique. The insert is
   `ON CONFLICT DO NOTHING`; a duplicate webhook gets `200 {"duplicate": true}` instead of `202`, and nothing
   new is written. This also holds for concurrent duplicates (the unique index decides).
2. **Consumer** (idempotent receiver / inbox): for each message, in **one transaction**:
   `INSERT INTO processed_events (consumer, event_id) … ON CONFLICT DO NOTHING RETURNING`; if a row came back,
   apply the side effect (upsert into `entity_state`), then commit. If nothing came back, it is a duplicate:
   skip. Only **after** the DB commit is the Kafka offset committed. A crash between the two means Kafka
   redelivers, and the dedup row turns that into a no-op.
3. `entity_state` keeps `applied_events` per subject, so tests and the chaos demo can *prove* an event was
   applied exactly once. It also ignores events older than the stored `last_occurred_at` (out-of-order safety).
4. Side effects outside our DB (calls to a downstream API, milestone 2) carry the `event_id` as their
   idempotency key, because they cannot join our transaction.

## Failure handling (milestone 2)

Every failure is put in one of four classes, and each class has one route:

| Class | Examples | Route |
|---|---|---|
| **Poison** | message is not valid JSON / not a valid envelope | straight to `events.v1.dlq` |
| **Permanent** | downstream answers 4xx (not 408/425/429), `PermanentError` | straight to `events.v1.dlq` |
| **Transient** | downstream timeout, 5xx, 429, any unexpected exception | a few quick in-place retries (backoff + jitter), then `events.v1.retry`, then `events.v1.dlq` |
| **Infrastructure** | our own Postgres is unreachable, producing to retry/DLQ fails | don't burn retries: commit what is done, seek back, back off, try again (blocks the partition until infra is back) |

- **In-place retries:** `HUB_RETRY_IN_PLACE_ATTEMPTS` attempts (default 3) with exponential backoff + full jitter,
  each attempt its own DB transaction (so a failed attempt leaves no dedup row).
- **Retry topic:** the message is re-produced to `events.v1.retry` with headers `x-attempt`, `x-not-before`
  (epoch ms), `x-error-type`, `x-error`, `x-original-topic/partition/offset` and the trace context. A second
  consumer loop (group `entity-sync-retry`, same process, run with `asyncio.gather`) waits until `x-not-before`
  and processes it again. After `HUB_RETRY_MAX_REDELIVERIES` (default 3) it goes to the DLQ.
- **Order of operations:** the copy to the retry/DLQ topic is produced and **acked before** the original offset is
  committed. A crash in between gives a duplicate copy, which the idempotent consumer absorbs. Nothing is lost.
- **Ordering trade-off:** a retried event leaves its partition, so a later event for the same entity can overtake
  it. `entity_state` already ignores older data (`last_occurred_at`), and the downstream call is only made for the
  latest event of an entity.
- **DLQ replay:** `python -m hub.dlq list` shows the dead letters; `python -m hub.dlq replay --event-id …`
  (or `--error-type`, `--all`) re-produces them to `events.v1` with the same key. Replay is stateless and safe to
  repeat, because processing is idempotent end to end.

## Downstream side effects (milestone 2)

The consumer syncs customers to a mock ERP (`erp-mock`, FastAPI) with `PUT /customers/{id}` and
`Idempotency-Key: <event_id>`. The HTTP call runs **inside** the consumer's DB transaction, after the dedup insert:

- ERP fails → DB transaction rolls back (no dedup row) → retried later with the **same** key.
- ERP succeeded but our commit failed (or we crashed) → retried → ERP sees a known key and answers the stored
  response without applying it again.
- The mock stores idempotency keys, joins concurrent requests with the same key (one `asyncio.Future` per key),
  does not store failed responses, and counts applies per key so tests can prove "applied once". Latency, failure
  rate and per-customer faults (status + how many times) can be set at runtime via `POST /admin/faults`.

## Webhook authenticity (milestone 2)

Stripe scheme for every source: header `Stripe-Signature` (stripe) or `X-Hub-Signature` (generic) with
`t=<unix ts>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Verified on the raw bytes, constant-time compare,
several `v1` values allowed (secret rotation), timestamp tolerance 300 s (replay protection). Invalid → `401`,
nothing stored. Secrets come from `HUB_STRIPE_WEBHOOK_SECRET` / `HUB_GENERIC_WEBHOOK_SECRET`; with
`HUB_REQUIRE_SIGNATURES=true` (default) the ingest refuses to start if one is missing.
`python -m hub.send` signs and posts a payload for local testing.

## Repo layout

```
src/hub/
  config.py        settings from env (pydantic-settings)
  db.py            asyncpg pool, migrations
  schema.sql       tables
  events.py        envelope + per-source normalizers
  outbox.py        ingest write (raw + outbox in one tx)
  ingest.py        FastAPI app
  relay.py         outbox → Kafka worker
  consumer.py      Kafka → idempotent processor, retries, retry topic, DLQ
  errors.py        failure classes (transient / permanent)
  signing.py       webhook HMAC signatures
  send.py          CLI: sign + post a webhook
  erp.py           ERP client (idempotency key, error classification)
  erp_mock.py      mock ERP service with fault injection
  dlq.py           CLI: list / replay dead letters
  kafka.py         producer/consumer/topic helpers
  telemetry.py     OpenTelemetry setup + context propagation helpers
tests/             pytest + pytest-asyncio (DB-backed; e2e against the running stack)
docs/              design.md, milestones.md
Dockerfile, docker-compose.yml, .env.example
deploy/helm/       (milestone 5)
loadtest/          (milestone 6)
```
