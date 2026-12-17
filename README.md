# event-integration-hub

Event-driven integration hub: webhooks (and later pollers) → normalized events → idempotent consumers, built to
lose nothing and process nothing twice. Python 3.12 + asyncio, PostgreSQL transactional outbox, Kafka,
OpenTelemetry. Later milestones add retries/DLQ, Prometheus/Grafana, k3s + Helm, and chaos and load tests.

**Status:** milestone 1 of 6 done (2026-12-17): ingest → outbox → Kafka → idempotent consumer, with tracing.
See [docs/design.md](docs/design.md) and [docs/milestones.md](docs/milestones.md).

## How it works

```
POST /webhooks/{source} ─▶ ingest (FastAPI) ─▶ Postgres: inbound_webhooks + outbox  (one transaction)
                                                   │
                         relay (asyncio) ◀── SELECT … FOR UPDATE SKIP LOCKED
                               │ produce, wait for acks, mark published
                               ▼
                         Kafka  events.v1  (key = source|subject)
                               │ consumer group, manual offset commit
                               ▼
                         consumer (asyncio) ─▶ Postgres: processed_events + entity_state  (one transaction)
```

- **No loss:** the webhook is answered only after the raw request and the outbox event are committed together.
  The relay marks rows published only after Kafka acks them. The consumer commits its Kafka offset only after
  its DB transaction.
- **No double processing:** the event id is deterministic (`uuid5(source:upstream id)`). Ingest drops duplicate
  webhooks on a unique key. The consumer inserts `(consumer, event_id)` into `processed_events` in the same
  transaction as the side effect, so redeliveries (relay re-publish, consumer crash before offset commit) become
  no-ops.
- **Tracing:** one trace per event across ingest → relay → consumer (W3C `traceparent` is stored in the outbox
  row and copied into Kafka headers). View it in Jaeger.

## Run it

Needs Docker Desktop (or Docker Engine with Compose v2).

```bash
docker compose up -d --build
```

| What | Where |
|---|---|
| Ingest API (+ OpenAPI docs) | http://localhost:8000/docs |
| Jaeger UI (traces) | http://localhost:16686 |
| Postgres | `localhost:5433`, user/db `hub`, password `hub` (local dev only) |
| Kafka (from the host) | `localhost:29092` |

Send a Stripe-shaped event, twice:

```bash
curl -s -X POST localhost:8000/webhooks/stripe -H 'content-type: application/json' \
  -d '{"id":"evt_demo_1","type":"customer.updated","created":1765000000,
       "data":{"object":{"id":"cus_demo","object":"customer","email":"demo@example.com"}}}'
# -> 202 {"event_id": "...", "duplicate": false}; run it again -> 200 {"duplicate": true}

docker compose exec postgres psql -U hub -c "select subject, applied_events, last_type from entity_state"
# customer:cus_demo | 1 | customer.updated
```

Generic source: `POST /webhooks/generic` with an `Idempotency-Key` header and a body with `type`, `subject`,
optional `occurred_at` and `data`.

## Tests

pytest + pytest-asyncio, against a real Postgres (a separate `hub_test` database). Covered: duplicate webhooks
(sequential and 20 concurrent), duplicate Kafka deliveries (sequential and concurrent), relay crash after publish
(re-publish → still applied once), consumer crash before offset commit (redelivery → no-op), a failure inside
the consumer transaction (no dedup row left behind, retried without loss), parallel relays (`SKIP LOCKED`, no row
taken twice), out-of-order events, plus end-to-end tests through HTTP, Kafka and the consumer.

In Docker (runs everything, including the end-to-end tests against the running stack):

```bash
docker compose up -d --build
docker compose --profile test run --rm --build tests
```

On the host (needs [uv](https://docs.astral.sh/uv/) and the compose stack's Postgres; e2e tests are skipped unless
`E2E_BASE_URL` is set):

```bash
uv sync
uv run pytest
```

## Layout

```
src/hub/   config, db + schema.sql, events (envelope + normalizers), outbox, ingest, relay, consumer, kafka, telemetry
tests/     unit, DB-backed and e2e tests
docs/      design and milestones
```

Configuration is through environment variables (`HUB_*`, `OTEL_*`); see [.env.example](.env.example).
