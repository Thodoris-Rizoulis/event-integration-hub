# Design

Agreed with Teo on 2026-12-17. Scope source: the idea card (`freelance/growth/ideas/event-integration-hub.md`).

## Goal

Receive events from external systems (Stripe webhooks, a Gmail poller, an ERP mock), normalize them into one
event envelope, and deliver them to consumers that sync data, with **zero loss** and **zero double processing**,
fully observable, running on Kubernetes.

## Architecture

```
 Stripe (CLI) / generic                  Gmail API (mock), ERP orders
        │ HTTP POST /webhooks/{source}            │ polled
        ▼                                         ▼
 ┌──────────────┐   one DB transaction   ┌─────────────────────────────┐   ┌──────────────┐
 │ ingest       │ ─────────────────────▶ │ PostgreSQL                   │◀──│ pollers      │ page + cursor
 │ FastAPI,async│  inbound_webhooks +    │  inbound_webhooks (raw)      │   │ asyncio tasks│ in one tx
 └──────────────┘  outbox row            │  outbox (normalized events)  │   └──────────────┘
                                         │  poller_checkpoints          │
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

 Traces: ingest (or a poll) → relay → consumer share one trace (W3C traceparent stored in the outbox row,
 copied into Kafka headers). Exported over OTLP to the OTel Collector, which forwards to Jaeger.
 Metrics: every service exposes /metrics; Prometheus scrapes, Grafana shows (milestone 4).
```

All services (ingest, relay, consumer, pollers, mocks) are one Python package (`hub`) and one Docker image with different commands.

## Decisions

| Topic | Decision | Why |
|---|---|---|
| Language | Python 3.12 + asyncio | Closes the asyncio gap. |
| Broker | **Kafka** (apache/kafka, KRaft, single node in compose), client `aiokafka` | Most requested in job ads; consumer groups, partitions, replay by offset. NATS JetStream is lighter on the VPS but a weaker market signal. |
| Outbox → broker | **Python polling relay** with `FOR UPDATE SKIP LOCKED` | Our own code (asyncio, batching, backpressure), safe with several replicas. Debezium/CDC is more config than code and much heavier. |
| DB access | `asyncpg`, plain SQL | No ORM magic; the SQL is the point of the project. |
| Schema migrations | `src/hub/schema.sql` (idempotent DDL), applied by a one-shot `migrate` service | Enough for now; move to Alembic if the schema starts changing. |
| Tracing | OpenTelemetry SDK, OTLP/HTTP → OTel Collector → Jaeger v2 | Collector decouples services from the backend. |
| Metrics | prometheus-client, Prometheus scrape, Grafana | Pull model, standard; exemplars link metrics to traces. |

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

## Pollers (milestone 3)

`python -m hub.pollers` runs one asyncio task per configured poller (`asyncio.TaskGroup`). Each keeps a cursor in
`poller_checkpoints` and writes every page of changes **in one transaction with the cursor update**:

| Crash point | Effect |
|---|---|
| before the commit | no outbox rows, cursor unchanged → the page is read again |
| after the commit | the next poll starts after the page |
| page read twice (resync, overlap, two instances) | the unique `(source, idempotency_key)` drops repeats |

- **Cursor = compare-and-set** (`UPDATE … WHERE cursor = <old>`): if two instances run by mistake, the slower one's
  transaction rolls back (`CheckpointConflict`) instead of moving the cursor backwards.
- **Gmail** (a mock with the Gmail REST shapes; no OAuth): first run = full sync (`messages.list`, capped by
  `HUB_POLLER_INITIAL_SYNC_MAX`) with the cursor taken from `profile.historyId` *before* listing, then incremental
  `history.list?startHistoryId=…`. Mid-pagination the cursor is the last history record read. `404` (history
  expired) → full resync, deduplicated. `messages.get` runs with bounded concurrency (`asyncio.Semaphore`,
  `HUB_GMAIL_FETCH_CONCURRENCY`); a message deleted before it is fetched is skipped. Event id = `gmail:<mailbox>:<id>`,
  subject = `thread:<threadId>`.
- **ERP orders**: keyset pagination over `(updated_at, id)`, so rows sharing a timestamp across a page boundary are
  neither skipped nor repeated (a plain `updated_at > cursor` would skip them). One event per order version
  (`order:<id>:v<version>`). A poller sees *state*, not a change log: two updates between polls give one event.
  Events from the ERP are never synced back to it.
- Each page that brings events is one trace (`<poller> page`), carried through the outbox to the relay and the
  consumer. Polls that find nothing record no spans (milestone 4: background chatter is suppressed).

## Backpressure (milestone 3)

| Where | Signal | Reaction |
|---|---|---|
| Consumer | a partition's in-process queue reaches `HUB_CONSUMER_QUEUE_SIZE` (slow downstream) | `pause()` that partition; `resume()` at half |
| Ingest | outbox lag: unpublished rows > `HUB_OUTBOX_MAX_BACKLOG` or oldest > `HUB_OUTBOX_MAX_AGE_S` | `503` + `Retry-After`, nothing stored |
| Pollers | same outbox lag | skip the cycle / stop between pages; cursor stays |
| Relay | how full and how slow the last batch was | batch size doubles while full (up to max), halves when slow or drained |

- **Consumer:** one fetcher calls `getmany()` and fills one bounded `asyncio.Queue` per partition; one worker task
  per partition handles records in order (partitions in parallel). Pausing instead of blocking keeps the fetcher
  polling, so the consumer keeps its group membership (`max.poll.interval.ms`) and other partitions keep moving;
  memory is bounded by `queue_size + max_records` per partition; Kafka holds the rest. Workers commit offsets
  after handling (every `HUB_CONSUMER_COMMIT_INTERVAL_S` and when the queue runs empty). An infrastructure error
  drops the partition's queue, seeks back to the failed record and ignores stale prefetched records until that
  offset comes back. On rebalance the revoked partitions' workers are cancelled and their done offsets committed;
  cancelling mid-record is safe because processing is idempotent.
- **Ingest/pollers:** the lag reading (`backpressure.OutboxMonitor`) is one query on the partial index, counted
  only up to the limit + 1, and reused for `HUB_OUTBOX_LAG_REFRESH_S` (1 s) by all requests of a process, so the
  limit is soft. Webhook senders retry 503s (Stripe does; `hub.send` honours `Retry-After`), so shedding loses
  nothing.
- `python -m hub.lag [--watch N]` prints the outbox backlog and the consumer lag per partition.

## Stripe (milestone 3)

The ingest already verifies the Stripe scheme on the raw bytes; `stripe listen` adds a `v0` signature, which is
ignored. Objects without an id (e.g. `balance`) use the object type as subject. The compose profile `stripe` runs
`stripe/stripe-cli` with `listen --forward-to http://ingest:8000/webhooks/stripe`; it needs a **test-mode** key in
`.env` (`STRIPE_API_KEY`) and the printed `whsec_…` as `STRIPE_WEBHOOK_SECRET`.

## Observability (milestone 4)

```
 ingest / relay / consumer / pollers ──OTLP──▶ OTel Collector ──OTLP──▶ Jaeger        (traces)
        │ /metrics (Prometheus, OpenMetrics)       │ :8888 own metrics
        ▼                                           ▼
   Prometheus (scrape 5 s, alert rules, exemplar storage) ──▶ Grafana (provisioned dashboard + datasources)
```

- **Metrics** (`src/hub/metrics.py`, prometheus-client): the ingest serves `/metrics` on its API port; relay,
  consumer and pollers on `HUB_METRICS_PORT` (9100).

  | Area | Metrics |
  |---|---|
  | Ingest | `hub_webhooks_total{source,outcome}` (accepted, duplicate, invalid_signature, invalid, unknown_source, shed), `hub_ingest_request_seconds` |
  | Outbox / relay | `hub_outbox_backlog`, `hub_outbox_oldest_age_seconds` (read by the relay every 5 s), `hub_outbox_publish_delay_seconds` (DB clock), `hub_relay_published_total`, `hub_relay_publish_seconds`, `hub_relay_batch_size`, `hub_relay_publish_failures_total` |
  | Consumer | `hub_consumer_events_total{topic,outcome}`, `hub_consumer_process_seconds`, `hub_end_to_end_seconds{source}` (received → applied), `hub_consumer_lag{topic,partition}` (high watermark − next offset), `hub_consumer_queue_depth`, `hub_consumer_paused`, `hub_consumer_pauses_total`, `hub_consumer_in_place_retries_total`, `hub_dlq_messages_total{error_type}`, `hub_consumer_infra_errors_total` |
  | Downstream | `hub_erp_request_seconds{outcome}` |
  | Pollers | `hub_poller_polls_total{poller,outcome}`, `hub_poller_events_total`, `hub_poller_last_success_timestamp_seconds` |

  Labels stay low-cardinality (no event ids; unknown webhook sources share one label value). Partition gauges are
  removed when a partition is revoked.
- **Exemplars:** the processing, end-to-end and ERP histograms attach the current `trace_id`. Prometheus keeps them
  (`--enable-feature=exemplar-storage`, OpenMetrics scrape); the Grafana Prometheus datasource maps `trace_id` to
  the Jaeger datasource, so a dot on a latency panel opens that event's trace.
- **OTel Collector** in front of Jaeger: services only know `otel-collector:4318`; memory limiter + exporter-level
  batching/queue. Moving to Tempo or adding a backend is a collector config change. Its own span counters are
  scraped too (accepted / refused / sent).
- **Trace hygiene:** outgoing httpx calls are traced (ERP, Gmail) and the mock ERP traces its server side, so the
  downstream call shows in the event's trace. Background work (the relay's outbox poll, lag checks, empty polls,
  health checks, the ERP's `/orders` feed) runs under `suppress_instrumentation` or is excluded, so Jaeger holds
  event traces instead of a root trace every few hundred milliseconds.
- **Dashboard as code:** `deploy/grafana/build_dashboard.py` generates `deploy/helm/event-hub/files/grafana/dashboards/event-hub.json`,
  provisioned read-only. Tests check that the JSON matches the generator, panels don't overlap, and every metric a
  panel or alert queries is one the services export.
- **Alerts** (`deploy/helm/event-hub/files/prometheus/alerts.yml`): HubServiceDown, OutboxLagging, ConsumerLagHigh, DeadLetters,
  IngestSheddingLoad, PollerStale, EndToEndLatencyHigh; unit-tested with `promtool test rules`. No Alertmanager
  (routing is out of scope locally): alerts show in Prometheus and Grafana.

## Kubernetes (milestone 5)

One Helm chart, `deploy/helm/event-hub`, installs the whole stack into one namespace, sized to share a
2 vCPU / 8 GB VPS with other live sites.

| Piece | How | Why |
|---|---|---|
| Kafka | StatefulSet, 1 KRaft node, 5 Gi PVC, 512 MB heap | Strimzi's operator alone costs ~0.5 GB; one broker is enough for a demo. Same image as compose. |
| Postgres | StatefulSet, 1 instance, 5 Gi PVC | CloudNativePG is the production answer (failover, backups); a plain StatefulSet keeps the footprint small. |
| Migrations | init container `python -m hub.db` in every app pod | The DDL is idempotent and serialized by an advisory lock, so no hook ordering is needed. |
| ingest | Deployment (2), Service; readiness and liveness on `/healthz` | Stateless; `/healthz` checks the database. |
| relay | Deployment (1, can scale) | `FOR UPDATE SKIP LOCKED` makes extra relays safe. |
| consumer | Deployment + HPA on CPU, 1 to 3 pods | 3 partitions, so a 4th consumer would sit idle. Lag-based scaling needs KEDA or prometheus-adapter: not added. |
| pollers | Deployment, 1 replica, `Recreate` | The CAS checkpoints make two pollers safe, but one is the intended shape. |
| Mocks, Jaeger, collector, Prometheus, Grafana | Deployments | Prometheus finds pods through `kubernetes_sd` (namespace Role only) and keeps compose's job names, so dashboards and alerts are unchanged. |

- **One source for the config files:** the collector config, alert rules (and their tests), Grafana provisioning
  and the dashboard JSON live in the chart's `files/`. Compose mounts the same files; only Prometheus's scrape
  config differs (static targets vs pod discovery).
- **Fixed Service names** (`postgres`, `kafka`, `jaeger`, ...) so those files work in both places. The cost: one
  release per namespace.
- **Secrets:** the chart only references a Secret (`existingSecret`, default `event-hub`) holding the database
  password and the webhook secrets. It is created with `kubectl create secret` from values outside git; nothing
  secret is in `values.yaml`.
- **Images without a public registry:** a registry pod on the host network, bound to `127.0.0.1:5005`, with
  containerd pointed at it through `/etc/rancher/k3s/registries.yaml`. Images are built and pushed on the VPS,
  so upgrades need no sudo and no registry credentials, and nothing outside the node can reach the registry.
- **No public exposure:** Traefik and ServiceLB are disabled on the k3s server, because the VPS's nginx already owns
  80/443. Grafana, Jaeger and the ingest are reached with `kubectl port-forward` over an SSH tunnel. Publishing the
  ingest for real Stripe webhooks would be one nginx location to a NodePort; not done.
- **Probes and limits on everything**, with requests sized so the whole release asks for about 2.5 GB.
- **Graceful shutdown:** pods get SIGTERM. The consumer drains its partition queues and commits offsets within
  `consumer_shutdown_grace_s` (10 s), inside the 30 s termination grace period.
- **Alerts across pod replacement:** a replaced pod's series lingers until Prometheus marks it stale (up to 5 min
  if Prometheus restarted at the same time). Per-poller rules aggregate (`min by (poller)`) so an old pollers pod
  can't fire PollerStale; found on the cluster after an upgrade that restarted both.
- **Scale through Helm values,** not `kubectl scale`: Helm 4 applies server-side, and a field another manager
  changed makes the next upgrade conflict.
- **Rebalancing:** scaling the consumer Deployment moves partitions between pods. Prometheus labels every series
  with its pod, and the dashboard has a "partitions per consumer pod" panel.

## Chaos and load (milestone 6)

Both run against the stack on k3s, with traffic from k6 running as a Job inside the cluster
(`loadtest/webhooks.js`): signed Stripe-style webhooks at a constant arrival rate. A request answered 503
(backpressure) or failing at the network level is retried after `Retry-After`, the way Stripe retries, so every
event is eventually acknowledged unless the hub stays down. k6 counts the unique events it saw acknowledged.

**Runs are isolated by id.** Each run uses its own event ids (`evt_<run>_n`) and customers (`cus_<run>_n`), so the
checks count that run only, on a stack that already holds other data.

**The check** (`python -m hub.chaos verify`, run inside the cluster after the pipeline drains):

| Invariant | How it is measured |
|---|---|
| Nothing lost at ingest | outbox rows of the run == events k6 saw acknowledged |
| Nothing stuck | no outbox row of the run left unpublished |
| Nothing lost downstream | one `processed_events` row for every event of the run |
| Nothing processed twice | `sum(entity_state.applied_events)` over the run's customers == events (the projection increments once per applied event, so a double application shows up as a higher sum) |
| No double side effect | the ERP mock applied no idempotency key more than once |

The duplicates that were thrown at the system are counted from Prometheus (`hub_webhooks_total{outcome="duplicate"}`,
`hub_consumer_events_total{outcome="duplicate"}`), so a pass also shows that the dedup paths were exercised.

**Scenarios** (`chaos/hubctl.py scenario all`), each under load:

| Scenario | Fault |
|---|---|
| consumer-kill | SIGKILL the consumer process in every consumer pod, twice, mid-batch: records processed but not yet committed are redelivered |
| relay-kill | SIGKILL the relay process twice while it publishes: rows published but not yet marked would be published again |
| duplicates | 30% of webhooks delivered again (half concurrently), then every Kafka record of the run re-produced to the topic |
| slow-erp | ERP at 300 ms and 20% 503s for 45 s: in-place retries, retry topic, and any dead letters replayed afterwards |
| kafka-restart | SIGKILL the broker's JVM: the relay keeps rows in the outbox until Kafka is back, the consumer reconnects |

Faults are a real `kill -9` of the app process (python, or java for Kafka) inside the pod, because the graceful
path is the easy one. `kubectl delete pod --force` is not enough: the kubelet still sends SIGTERM and waits a
second or two, and the consumer uses that time to commit cleanly (a first run that way showed 1 redelivery instead
of hundreds). A process that is PID 1 cannot be SIGKILLed from inside its own container, so the chart has
`chaos.shareProcessNamespace` (off by default; on for the test runs): the pause container becomes PID 1 and the
app can be killed; the container then restarts in place. A dead letter in `slow-erp` is not a loss: it is the designed outcome for an event that ran out
of retries, and replaying it (`python -m hub.dlq replay --all`) is the recovery; the run passes only after that.

**Load** (`chaos/hubctl.py load --rates ...`): one k6 run per rate, each followed by the same check. Measured per
rate: events/s acknowledged and applied, ingest ack latency (k6), end-to-end p95 from webhook received to
applied (`hub_end_to_end_seconds`), the highest consumer lag, how long the backlog took to drain, and (on the
shared VPS) the response time of a neighbour site while the load runs.

## Repo layout

```
src/hub/
  config.py        settings from env (pydantic-settings)
  db.py            asyncpg pool, migrations
  schema.sql       tables
  events.py        envelope + per-source normalizers
  outbox.py        outbox write (raw + outbox row in one tx), used by ingest and pollers
  ingest.py        FastAPI app
  relay.py         outbox → Kafka worker
  consumer.py      Kafka → partition workers (pause/resume) → idempotent processor, retries, retry topic, DLQ
  backpressure.py  outbox lag reading and limits
  pollers.py       Gmail + ERP order pollers, checkpoints
  gmail_mock.py    Gmail-shaped mock API
  lag.py           CLI: outbox + consumer lag
  metrics.py       Prometheus metrics + exemplar helper
  errors.py        failure classes (transient / permanent)
  signing.py       webhook HMAC signatures
  send.py          CLI: sign + post a webhook
  erp.py           ERP client (idempotency key, error classification)
  erp_mock.py      mock ERP service with fault injection
  dlq.py           CLI: list / replay dead letters
  chaos.py         CLI: verify one load run (zero loss / zero double), re-produce Kafka records (replay)
  kafka.py         producer/consumer/topic helpers
  telemetry.py     OpenTelemetry setup + context propagation helpers
tests/             pytest + pytest-asyncio (DB-backed; e2e against the running stack)
docs/              design.md, milestones.md, img/ (screenshots)
deploy/            prometheus/prometheus.yml (compose scrape config), grafana/build_dashboard.py,
                   k3s/ (cluster setup notes), helm/event-hub/ (chart; files/ holds the collector config,
                   alerts + alert tests, Grafana provisioning and dashboard JSON shared with compose)
Dockerfile, docker-compose.yml, .env.example
loadtest/          webhooks.js: k6 load (signed webhooks, constant rate, retries on 503, duplicates)
chaos/             hubctl.py: chaos scenarios and load runs against k8s (stdlib + kubectl); results/ raw JSON lines
```
