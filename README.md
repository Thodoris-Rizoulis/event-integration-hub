# event-integration-hub

Event-driven integration hub: webhooks (and later pollers) → normalized events → idempotent consumers, built to
lose nothing and process nothing twice. Python 3.12 + asyncio, PostgreSQL transactional outbox, Kafka,
OpenTelemetry. Later milestones add pollers and backpressure, Prometheus/Grafana, k3s + Helm, and chaos and load
tests.

**Status:** milestone 2 of 6 done (2026-12-17): signed webhooks → outbox → Kafka → idempotent consumer that syncs
a downstream ERP, with retries, a retry topic, a DLQ and replay, and tracing.
See [docs/design.md](docs/design.md) and [docs/milestones.md](docs/milestones.md).

## How it works

```
POST /webhooks/{source} ─▶ ingest (FastAPI): verify HMAC signature
   (Stripe-style signed)        │ one transaction
                                ▼
                   Postgres: inbound_webhooks + outbox
                                │ relay (asyncio): SELECT … FOR UPDATE SKIP LOCKED, produce, wait for acks, mark
                                ▼
                   Kafka  events.v1  (key = source|subject)
                                │ consumer group, manual offset commit
                                ▼
          consumer (asyncio) ── one transaction: processed_events (dedup) + entity_state
                │               + PUT /customers/{id} on the ERP with Idempotency-Key = event_id
                │ fails?
                ├─ transient (5xx, timeout, bug): 3 quick retries, then events.v1.retry (delay, up to 3 times)
                ├─ permanent (4xx) or undecodable: events.v1.dlq
                └─ our own DB down: rewind, back off, try again (nothing skipped)
          events.v1.dlq ──▶ python -m hub.dlq list / replay ──▶ events.v1
```

- **No loss:** the webhook is answered only after the raw request and the outbox event are committed together.
  The relay marks rows published only after Kafka acks them. The consumer commits its Kafka offset only after its
  DB transaction, or after the copy to the retry/DLQ topic was acked.
- **No double processing:** the event id is deterministic (`uuid5(source:upstream id)`). Ingest drops duplicate
  webhooks on a unique key. The consumer inserts `(consumer, event_id)` into `processed_events` in the same
  transaction as the side effects, so redeliveries (relay re-publish, consumer crash, retries, DLQ replays) are
  no-ops. The ERP call carries the event id as `Idempotency-Key`, so a retry after the ERP already applied it is
  answered from the ERP's idempotency store.
- **A bad message doesn't block the partition:** it moves to the retry topic and then the DLQ, while other events
  keep flowing.
- **Tracing:** one trace per event across ingest → relay → consumer → retries → replay (W3C `traceparent` is
  stored in the outbox row and carried in Kafka headers). View it in Jaeger.

## Run it

Needs Docker Desktop (or Docker Engine with Compose v2).

```bash
docker compose up -d --build
```

| What | Where |
|---|---|
| Ingest API (+ OpenAPI docs) | http://localhost:8000/docs |
| Mock ERP (+ fault injection) | http://localhost:8080/docs |
| Jaeger UI (traces) | http://localhost:16686 |
| Postgres | `localhost:5433`, user/db `hub`, password `hub` (local dev only) |
| Kafka (from the host) | `localhost:29092` |

Webhooks must be signed (`Stripe-Signature` for `stripe`, `X-Hub-Signature` for `generic`). Compose uses local-dev
secrets; set `STRIPE_WEBHOOK_SECRET` / `GENERIC_WEBHOOK_SECRET` in `.env` to override. `hub.send` signs for you.

### Demo 1: duplicates are applied once

```bash
EVT='{"id":"evt_demo_1","type":"customer.updated","created":1765000000,
      "data":{"object":{"id":"cus_demo","object":"customer","email":"demo@example.com"}}}'
docker compose exec ingest python -m hub.send stripe "$EVT" --times 3
# 202 {"event_id": "...", "duplicate": false}   then 200 {"duplicate": true} twice

docker compose exec postgres psql -U hub -c "select subject, applied_events from entity_state"
# customer:cus_demo | 1
```

### Demo 2: downstream outage → DLQ → fix → replay

```bash
# Make the ERP fail for one customer (503, forever)
curl -X PUT localhost:8080/admin/faults/customers/cus_demo2 -H 'content-type: application/json' -d '{"status":503}'

EVT='{"id":"evt_demo_2","type":"customer.updated","created":1765000000,
      "data":{"object":{"id":"cus_demo2","object":"customer","email":"demo2@example.com"}}}'
docker compose exec ingest python -m hub.send stripe "$EVT"
docker compose logs -f consumer      # 3 in-place retries, then events.v1.retry attempts 1..3, then events.v1.dlq

docker compose exec consumer python -m hub.dlq list
# 1:0  event=<uuid>  attempts=3  TransientError: erp 503: ...

curl -X DELETE localhost:8080/admin/faults/customers/cus_demo2      # "fix" the ERP
docker compose exec consumer python -m hub.dlq replay --event-id <uuid>
docker compose exec postgres psql -U hub -c "select subject, applied_events from entity_state where subject='customer:cus_demo2'"
# customer:cus_demo2 | 1
curl localhost:8080/admin/applies/<uuid>          # {"applies": 1}
```

ERP faults: `POST /admin/faults` with `{"latency_ms": 200, "failure_rate": 0.3, "customers": {...}}`, or per customer
`PUT /admin/faults/customers/{id}` with `{"status": 503, "times": 2}` (`times: null` = forever).
`replay` also takes `--error-type TransientError`, `--all` and `--dry-run`.

## Tests

pytest + pytest-asyncio, against a real Postgres (a separate `hub_test` database) and, for e2e, the running stack.

- **Ingest:** duplicate webhooks (sequential and 20 concurrent), bad requests store nothing, signatures (wrong
  secret, tampered body, stale/future timestamp, secret rotation).
- **Relay:** crash after publish (re-publish → still applied once), publish failure keeps rows, parallel relays
  never take the same row.
- **Consumer:** duplicate and concurrent deliveries, crash before offset commit, out-of-order events, failure
  inside the transaction leaves no dedup row, in-place retry, infra error rewinds without skipping.
- **Retries / DLQ:** routing per failure class, retry-topic delay, redeliveries exhausted → DLQ, producing the
  copy fails → offset not committed, recovery through the retry topic applied once, DLQ replay (twice) applied once.
- **Downstream:** ERP outage then recovery (applied once in the ERP), crash after the ERP call (answered from the
  ERP's idempotency store), 4xx → DLQ without retries, stale events not pushed, the mock's own idempotency
  (concurrent same key, failures not stored).
- **End to end** (HTTP → Kafka → consumer → ERP): duplicates, 50 events none lost, unsigned rejected, transient
  ERP failures recovered, poison event → DLQ while other traffic flows → replay twice → applied once.

In Docker (everything, including e2e):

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
src/hub/   config, db + schema.sql, events (envelope + normalizers), signing, outbox, ingest, relay,
           consumer (retries, retry topic, DLQ), errors, erp (client), erp_mock, dlq (CLI), send (CLI),
           kafka, telemetry
tests/     unit, DB-backed and e2e tests
docs/      design and milestones
```

Configuration is through environment variables (`HUB_*`, `OTEL_*`, `ERP_*`); see [.env.example](.env.example)
and [src/hub/config.py](src/hub/config.py).
