# event-integration-hub

Event-driven integration hub: webhooks and pollers → normalized events → idempotent consumers, built to lose
nothing and process nothing twice. Python 3.12 + asyncio, PostgreSQL transactional outbox, Kafka, OpenTelemetry,
Prometheus and Grafana, deployed with Helm on k3s, with chaos and load tests.

**Status:** all 6 milestones done (2026-12-18). Signed webhooks (Stripe-compatible) and pollers (a Gmail-shaped
mock, ERP orders) → outbox → Kafka → idempotent consumer that syncs a downstream ERP, with retries, a retry topic,
a DLQ and replay, backpressure end to end, traces through an OTel Collector, Prometheus metrics with exemplars,
a provisioned Grafana dashboard and tested alert rules, one Helm chart for the whole stack running on k3s on a
shared VPS, and chaos and load tests run there: [Chaos](#chaos-zero-loss-zero-double-processing) and
[Load test](#load-test). See [docs/design.md](docs/design.md) and [docs/milestones.md](docs/milestones.md).

## How it works

```mermaid
flowchart LR
    stripe["Stripe / Stripe CLI<br/>signed webhooks"] -->|POST /webhooks| ingest
    gmail["Gmail API (mock)"] -.->|polled| pollers
    erpo["ERP orders"] -.->|polled| pollers
    subgraph k3s["k3s (namespace event-hub)"]
        ingest["ingest<br/>FastAPI, async"]
        pollers["pollers<br/>asyncio"]
        pg[("Postgres<br/>inbound_webhooks · outbox<br/>processed_events · entity_state")]
        relay["relay<br/>outbox → Kafka"]
        kafka[["Kafka<br/>events.v1 · .retry · .dlq"]]
        consumer["consumer<br/>idempotent, per-partition workers"]
        obs["OTel Collector → Jaeger<br/>Prometheus → Grafana"]
    end
    erp["ERP API (mock)<br/>Idempotency-Key"]
    ingest -->|one tx: raw + outbox row| pg
    pollers -->|one tx: page + cursor| pg
    pg -->|SKIP LOCKED batches| relay
    relay -->|acks=all, then mark published| kafka
    kafka -->|manual offset commit| consumer
    consumer -->|one tx: dedup row + projection| pg
    consumer -->|PUT, same event id| erp
    ingest & relay & consumer & pollers -.->|traces, metrics| obs
```

In detail:

```
POST /webhooks/{source} ─▶ ingest (FastAPI): verify HMAC signature;      pollers (asyncio tasks): Gmail history,
   (Stripe / Stripe CLI)        │ 503 Retry-After if the outbox lags        ERP orders; cursor + page in one tx
                                │ one transaction                                │
                                ▼                                                ▼
                   Postgres: inbound_webhooks + outbox  ◀──────────────────────────┘
                                │ relay (asyncio): SELECT … FOR UPDATE SKIP LOCKED, produce, wait for acks, mark;
                                ▼                  batch size adapts to the backlog
                   Kafka  events.v1  (key = source|subject)
                                │ consumer group, manual offset commit
                                ▼ one bounded queue + worker per partition; full queue → pause(partition)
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
- **Pollers lose nothing either:** each page of changes is written to the outbox in the same transaction that
  advances the poller's cursor (Gmail `historyId`; ERP `(updated_at, id)` keyset). Expired Gmail history → full
  resync, deduplicated.
- **Backpressure, not buffering:** a slow downstream fills a partition's bounded queue and the consumer
  `pause()`s that partition (Kafka holds the backlog, other partitions keep moving, the consumer stays in its
  group); it `resume()`s as the queue drains. If the relay or Kafka fall behind, the outbox lag rises and the
  ingest answers `503 Retry-After` (Stripe retries) while the pollers wait.
- **Tracing:** one trace per event across ingest (or a poll) → relay → consumer → retries → replay (W3C
  `traceparent` is stored in the outbox row and carried in Kafka headers), sent through an OTel Collector to Jaeger.
- **Metrics:** every service exposes Prometheus metrics: webhooks by outcome, outbox backlog and age, publish
  delay, consumer lag per partition, paused partitions, processing and received → applied latency, retries, dead
  letters, ERP latency, poller health. Latency samples carry the trace id (exemplars), so Grafana links a slow
  point on a chart to its trace.

## Run it

Needs Docker Desktop (or Docker Engine with Compose v2).

```bash
docker compose up -d --build
```

| What | Where |
|---|---|
| Ingest API (+ OpenAPI docs) | http://localhost:8000/docs |
| Mock ERP (+ fault injection, orders) | http://localhost:8080/docs |
| Mock Gmail API (+ admin: new mail) | http://localhost:8081/docs |
| Grafana (dashboard "Event hub", anonymous read; admin/admin locally) | http://localhost:3000 |
| Prometheus (targets, alerts) | http://localhost:9090 |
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

### Demo 3: slow downstream → lag grows, nothing lost, catches up

```bash
curl -X POST localhost:8080/admin/faults -H 'content-type: application/json' -d '{"latency_ms": 200}'
# send a burst of 300 signed customer events (any loop over `python -m hub.send` works; the tests use hub.send.send)
docker compose exec consumer python -m hub.lag --watch 2
#   consumer_lag=237 {0: 84, 1: 87, 2: 66} ... 132 ... 41 ... 0
docker compose logs consumer | grep -E "paused|resumed"
#   paused events.v1-1: 62 records queued (downstream slow) ... resumed events.v1-1: 9 records queued
curl -X POST localhost:8080/admin/faults -H 'content-type: application/json' -d '{"latency_ms": 20}'
```

Measured locally (Docker Desktop, 2026-12-18): 300 events with the ERP at 200 ms per call, consumer lag peaked
at 237 and drained in ~20 s (mostly while the ERP was still slow: 3 partitions in parallel); 300 rows, each `applied_events = 1`, ERP `max_applies_per_key = 1`.

### Demo 4: relay down → ingest sheds load → sender retries → nothing lost

```bash
HUB_OUTBOX_MAX_BACKLOG=50 docker compose up -d ingest pollers   # low limit for the demo
docker compose stop relay
# send 120 events once each: the first ~50 get 202, the rest 503 with Retry-After: 5 and
#   {"error":"backpressure","backlog":51,...}; the pollers log "pausing, outbox backlog 51"
docker compose start relay        # the sender's retries now get 202 (or 200 for the ones already accepted)
docker compose up -d ingest pollers                             # back to the default limits
```

Measured locally: 120 events, first attempt 59 × 202 and 61 × 503; after the relay came back, the retries gave
61 × 202 and 59 × 200 (duplicates); 120 applied, each once. The limit is soft: the lag reading is reused for
`HUB_OUTBOX_LAG_REFRESH_S` (1 s), so a few more than 50 get in.

### Demo 5: pollers

```bash
curl -X POST localhost:8081/admin/messages -H 'content-type: application/json' \
     -d '{"sender": "teo@example.com", "subject": "hello", "count": 3}'     # new mail in the mock mailbox
curl -X POST localhost:8080/admin/orders -H 'content-type: application/json' -d '{"total": 42.5}'
docker compose exec postgres psql -U hub -c "select source, subject, last_type from entity_state where source in ('gmail','erp')"
docker compose exec postgres psql -U hub -c "select * from poller_checkpoints"
```

In Jaeger, service `hub-pollers`: one trace per poll, through `events.v1 publish` (relay) to `events.v1 process`.

### Real Stripe test-mode events (Stripe CLI)

Needs your own Stripe account in **test mode**. Keys stay in `.env` (git-ignored), never in compose or git.

```bash
# .env: STRIPE_API_KEY=sk_test_...   (Dashboard → Developers → API keys, test mode)
docker compose --profile stripe run --rm stripe-cli listen --print-secret      # prints whsec_...
# .env: STRIPE_WEBHOOK_SECRET=whsec_...   then restart the ingest so it uses it:
docker compose up -d ingest
docker compose --profile stripe up -d stripe-cli                               # stripe listen --forward-to ingest
docker compose --profile stripe run --rm stripe-cli trigger customer.updated
docker compose logs stripe-cli ingest consumer
```

What is verified without a Stripe account: real-shaped test-mode events (`customer.updated`, an id-less
`balance.available`) signed the way `stripe listen` signs (`t=…,v1=…,v0=…`), retried deliveries of the same event,
and that a re-serialized body fails verification (tests/test_stripe_cli.py). The live CLI path above has not been
run yet.

## Observability

![Grafana dashboard](docs/img/grafana-dashboard.png)

The dashboard is generated by [deploy/grafana/build_dashboard.py](deploy/grafana/build_dashboard.py) and
provisioned read-only, together with the Prometheus and Jaeger datasources. The screenshot is from about 150 s of
demo traffic: 4,928 signed webhooks (about 33/s on average, ~40/s at the peak) with some duplicates, the ERP slowed
to 150 ms for 45 s, one customer whose ERP calls always fail (its events go to the DLQ), and polled mail and orders.
The slow ERP is visible as consumer lag (up to ~300 per partition), paused partitions and an end-to-end p95 that
climbs to ~26 s; once the ERP is fast again the lag drains to 0 and nothing is lost (the DeadLetters alert fires for
the one bad customer).

![Trace in Jaeger](docs/img/jaeger-trace.png)

One webhook's trace across four services (226 ms, 23 spans): ingest (signature check, outbox insert, commit) →
relay publish → consumer (dedup insert, state update) → the ERP `PUT` with the mock ERP's server span → commit. The
trace context travels in the outbox row and the Kafka headers. Idle polling (the relay's outbox query, empty polls,
health checks) is kept out of the traces; a poll that finds new mail or orders starts its own trace.

Alert rules ([alerts.yml](deploy/helm/event-hub/files/prometheus/alerts.yml)): service down, outbox lagging, consumer
lag high, dead letters, ingest shedding load, poller stale, end-to-end p95 high. They are unit-tested:

```bash
docker run --rm -v "$PWD/deploy/helm/event-hub/files/prometheus:/p" -w /p --entrypoint promtool prom/prometheus:v3.17.0 test rules alerts_test.yml
```

## Kubernetes (k3s + Helm)

One chart, [deploy/helm/event-hub](deploy/helm/event-hub), installs everything into one namespace: Kafka (one
KRaft node) and Postgres as StatefulSets with volumes, ingest (2 replicas, PDB), relay, consumer (HPA on CPU, 1 to
3 pods for 3 partitions), pollers, the two mocks, the OTel Collector, Jaeger, Prometheus (pod discovery with a
namespace-only Role) and Grafana. Every container has probes, requests and CPU/memory limits, runs as non-root
with a read-only root filesystem where the image allows it, and migrations run as an init container. Secrets
come from a Kubernetes Secret created outside the chart. The collector config, alert rules and dashboard are the
same files compose uses. Setup on a VPS: [deploy/k3s/README.md](deploy/k3s/README.md).

```bash
helm install hub deploy/helm/event-hub -n event-hub          # after creating the namespace and secret
helm upgrade hub deploy/helm/event-hub -n event-hub --reuse-values \
  --set consumer.autoscaling.enabled=false --set consumer.replicas=3   # scale consumers through Helm
```

Verified on a local k3s v1.37 cluster (k3s in Docker, same versions as the VPS plan):

- All pods come up Ready. The whole test suite (111 tests, including the e2e ones against the running stack and
  the Prometheus check) passes when run as a pod inside the cluster.
- Consumers scaled 1 → 3 → 2 during 4 minutes of load (5,975 signed webhooks at ~25/s): each rebalance moved
  the partitions between pods, and the database shows 5,975 received, 5,975 processed exactly once, and an empty
  outbox.

![Partitions moving between consumer pods](docs/img/k8s-rebalance.png)

What the cluster run turned up: Grafana 13 needs more than 256 MiB while it starts (at that limit it thrashed and
never got Ready), and a `kubectl scale` makes the next `helm upgrade` fail under Helm 4's server-side apply, so
scaling goes through Helm values.

### On the VPS

The same chart runs on a shared Hostinger VPS (2 vCPU, 8 GB, Ubuntu 26.04) next to four live sites behind nginx,
on k3s v1.37.4 without Traefik or ServiceLB. Nothing is exposed: the firewall allows only 22/80/443, the image
registry is a pod bound to `127.0.0.1:5005`, and the UIs are reached with `kubectl port-forward` over SSH. The
secret is generated on the server with `openssl rand`. Steps: [deploy/k3s/README.md](deploy/k3s/README.md).

- All 13 pods Ready after `helm upgrade --install ... --wait`; the 111 tests pass as a pod inside the cluster.
- Consumers scaled 1 → 3 → 2 through Helm during 5 minutes of load (7,440 signed webhooks at ~25/s): 7,440 events
  processed exactly once (no event id applied twice), nothing left in the outbox, and the ERP mock saw at most
  one apply per idempotency key.
- The live sites answered the same before and after the install (same HTTP codes), and the node still had
  ~3.5 GB of memory available with the hub running.

![Partitions and applied rate per consumer pod on the VPS](docs/img/k8s-vps-rebalance.png)

One thing the VPS turned up: a pod that sets only a CPU limit gets a request of the same size, and a 1-core request
did not fit next to the stack's 1.1 cores of requests on a 2-core node. Ad-hoc pods (tests, load) set small requests.

## Chaos: zero loss, zero double processing

Run on the VPS cluster (2 vCPU), each scenario under 30 signed webhooks/s from k6 for 75 s:
`python3 chaos/hubctl.py scenario all`. Faults are real `kill -9`s of the app process inside the pod, not graceful
shutdowns ([why and how](docs/design.md#chaos-and-load-milestone-6)). After each run the pipeline drains and
`python -m hub.chaos verify` checks the run against the database and the ERP: every webhook the hub acknowledged
is in the outbox, published, processed exactly once (one dedup row each), counted once by the projection, and no
ERP idempotency key was applied twice.

| Scenario | What happened | Events | Processed / applied | Result |
|---|---|---|---|---|
| consumer-kill | `kill -9` of the consumer in every consumer pod, twice, mid-batch. Kafka redelivered 704 records that had already been applied but not committed; all 704 were dropped as duplicates | 2,250 | 2,250 / 2,250 | pass |
| relay-kill | `kill -9` of the relay, twice, while publishing. The relay restarted and carried on from the outbox (no batch was caught between publish and mark this run, so nothing was re-published) | 2,251 | 2,251 / 2,251 | pass |
| duplicates | 996 extra deliveries of already-sent webhooks (half of them concurrent pairs), answered as duplicates; then all 2,250 Kafka records of the run re-produced to the topic: 2,250 duplicates dropped by the consumer | 2,250 | 2,250 / 2,250 | pass |
| slow-erp | ERP at 300 ms and 20% 503s for 45 s: 79 in-place retries, nothing reached the retry topic or the DLQ; end-to-end p95 (Prometheus) rose to ~48 s while the backlog built and drained | 2,250 | 2,250 / 2,250 | pass |
| kafka-restart | `kill -9` of the broker's JVM. While Kafka was away the outbox aged, the ingest shed 305 requests with `503 Retry-After`, k6 retried them (358 retries) and they were accepted later; the relay published everything once Kafka was back | 2,101 | 2,101 / 2,101 | pass |

Every run was fully drained ~8 s after k6 finished. The ERP applied every idempotency
key at most once in all five. Raw results: [chaos/results/2026-12-18.jsonl](chaos/results/2026-12-18.jsonl).

![Chaos runs in Grafana: records by outcome, lag, retries, webhooks by outcome](docs/img/chaos-runs.png)

The first pass used `kubectl delete pod --force` and showed 1 redelivery in consumer-kill instead of hundreds: the
kubelet still sends SIGTERM first, and the consumer used that second to commit. That is why the faults now kill the
process.

## Load test

k6 ([loadtest/webhooks.js](loadtest/webhooks.js)) as a Job in the same cluster, constant arrival rate, signed
Stripe-style `customer.updated` webhooks over 2,000 customers: `python3 chaos/hubctl.py load --rates 25,50,100,150`.
Everything runs on one 2 vCPU / 8 GB VPS that also serves four live sites. Throughput and end-to-end latency
(webhook stored by the ingest → applied by the consumer, so it includes the outbox, the relay, Kafka and the ERP
call) are computed from
the database for each run; ack latency is what k6 saw.

| Offered | Duration | Processed | Ingest ack p50 / p95 | End-to-end p50 / p95 | Max consumer lag | Node CPU | Zero loss / double |
|---|---|---|---|---|---|---|---|
| 25/s | 120 s | **25.0/s** | 6 / 18 ms | 0.15 / 0.22 s | 9 | ~40% | yes (3,001) |
| 50/s | 120 s | **50.0/s** | 6 / 23 ms | 0.18 / 0.25 s | 14 | ~55% | yes (6,001) |
| 75/s | 180 s | **74.9/s** | 6 / 30 ms | 0.23 / 0.54 s | 50 | ~66% | yes (13,501) |
| 100/s | 120 s | 79.8/s | 8 / 71 ms | 18.4 / 29.2 s | 2,382 | ~77% | yes (12,001) |
| 150/s | 120 s | 81.1/s | 11 / 135 ms | 61.3 / 96.4 s | 8,790 | ~85% | yes (18,000) |

- **Sustained: 75 events/s** with end-to-end p95 0.54 s and the lag flat. The ceiling is ~80 events/s: above
  it, the ingest keeps accepting (ack p95 135 ms at 150/s, nothing shed, because the outbox drains fast and the
  backlog sits in Kafka) and the consumer works through the backlog at ~80/s; at 150/s it was clear ~100 s after
  the load stopped. Nothing was lost or applied twice at any rate.
- **What limits it:** each partition is processed in order, one record at a time (a DB transaction plus the ERP
  call, 20 ms in the mock), and the topic has 3 partitions, so 3 consumer pods (the HPA maximum) are the most that
  help; the node is also at ~85% CPU there. More partitions and a bigger node would raise it; that was not measured.
- **The neighbours did not notice:** a portfolio site on the same VPS answered in p50 / p95 242 / 346 ms idle
  and 239 / 297 ms during the 150/s run.

![Load test in Grafana: webhooks by outcome, records by outcome, lag per partition, end-to-end latency](docs/img/load-test.png)

(The end-to-end panel tops out at 60 s because that is the histogram's largest bucket; the table uses the
database.)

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
- **Pollers:** first run = full sync then incremental, crash between outbox insert and cursor update (re-read,
  no duplicates), expired Gmail history → resync deduplicated, messages deleted before fetch, metadata fetches
  bounded by a semaphore, two pollers at once (compare-and-set cursor), ERP keyset with equal timestamps across a
  page boundary, order versions, back off on source errors, wait while the outbox is overloaded.
- **Backpressure:** outbox lag reading (capped count, age, cache), ingest 503 + Retry-After stores nothing and
  accepts the retry, adaptive relay batch, a stuck partition is paused and resumed while another keeps moving
  (bounded queue, nothing lost), partitions in parallel with per-partition order, rebalance mid-record.
- **Stripe CLI shape:** real-shaped events signed like `stripe listen`, retries, byte-exact signature.
- **Metrics:** every ingest outcome counted, unknown sources share one label, consumer outcomes and end-to-end
  latency, relay published rows and outbox delay, poller polls, ERP latency by outcome, exemplar = trace id,
  OpenMetrics negotiation. The dashboard JSON matches its generator, panels don't overlap, and every metric a
  panel or alert queries exists.
- **End to end** (HTTP/pollers → Kafka → consumer → ERP): duplicates, 50 events none lost, unsigned rejected,
  transient ERP failures recovered, poison event → DLQ while other traffic flows → replay twice → applied once,
  slow ERP → consumer lag builds → 180 events applied once after recovery, Gmail and ERP pollers end to end,
  Prometheus scrapes all services, loads the alert rules, counts the events and stores exemplars with trace ids.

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
           consumer (partition workers, retries, retry topic, DLQ), backpressure, pollers, errors,
           erp (client), erp_mock, gmail_mock, dlq (CLI), send (CLI), lag (CLI), chaos (verify + Kafka replay),
           kafka, telemetry, metrics
chaos/     hubctl.py (chaos scenarios + load runs on k8s, stdlib only), results/ (raw JSON lines)
loadtest/  webhooks.js (k6: signed webhooks at a constant rate, retries on 503, duplicate deliveries)
deploy/    helm/event-hub/ (chart; files/ = collector config, alerts + tests, Grafana provisioning + dashboard,
           shared with compose), k3s/ (VPS setup), prometheus/prometheus.yml (compose scrape config),
           grafana/build_dashboard.py
tests/     unit, DB-backed and e2e tests
docs/      design, milestones, screenshots
```

Configuration is through environment variables (`HUB_*`, `OTEL_*`, `ERP_*`, `GMAIL_*`); see [.env.example](.env.example)
and [src/hub/config.py](src/hub/config.py).
