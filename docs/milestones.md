# Milestones

About 3-4 weeks part-time in total. Each milestone ends with something that can be demoed.

## M1: Happy path with idempotency (~3-4 days) ✅ done 2026-12-17

FastAPI webhook ingest (async) → PostgreSQL transactional outbox → polling relay → Kafka → one idempotent
async consumer that keeps an `entity_state` projection.

- `docker compose up` brings up Postgres, Kafka (KRaft), Jaeger, migrate, ingest, relay, consumer.
- Normalizers for `stripe` (Stripe event shape) and `generic` (Idempotency-Key header).
- pytest + pytest-asyncio: duplicate webhooks (sequential and concurrent), duplicate Kafka delivery,
  relay crash after publish (re-publish), and an end-to-end test against the running stack.
- Basic OpenTelemetry: one trace from HTTP request through relay to consumer, visible in Jaeger.

**Demo:** post the same Stripe event 5 times → one outbox row, one applied update, one trace per delivery.

## M2: Retries, DLQ, downstream (~3-4 days) ✅ done 2026-12-17

- Consumer retries with exponential backoff + jitter, bounded; retry topic and `events.v1.dlq` topic with the error
  and attempt count in headers.
- DLQ replay command (re-publish selected DLQ messages) + test that replay is still applied once.
- Mock ERP downstream service (HTTP) that the consumer calls with `Idempotency-Key = event_id`; it can be made
  slow or flaky by config.
- Webhook signature verification (Stripe-style HMAC with timestamp tolerance).

**Demo:** a poison message ends in the DLQ while the partition keeps moving; replay after the fix.

Built as planned, plus: failure classes (poison / permanent / transient / infrastructure, see design.md), retries
and dead letters stay in the event's trace, `python -m hub.send` to sign test webhooks.

## M3: Real sources and backpressure (~3-4 days) ✅ done 2026-12-18

- Stripe: verified webhooks from the Stripe CLI (`stripe trigger …`) in test mode.
- Pollers: Gmail (or a Gmail-shaped mock) and ERP poller with a stored cursor/checkpoint, written as asyncio tasks.
- Backpressure: bounded in-process queues, consumer `pause()`/`resume()` when the downstream is slow, ingest answers
  `503 Retry-After` when outbox lag passes a threshold. Relay batch size adapts to lag.

**Demo:** slow downstream → consumer lag grows, nothing is dropped, catches up when the downstream recovers.

Built as planned, with two limits: the Gmail poller talks to a Gmail-shaped mock (no OAuth / real mailbox), and
the live Stripe CLI path is wired (compose profile `stripe`) but needs Teo's test-mode key to run; the Stripe side
is verified with real-shaped, CLI-style signed events. Also added: one worker per partition (partitions processed
in parallel), compare-and-set poller cursors, `python -m hub.lag`, `hub.send` retries 503s.

## M4: Observability (~3 days) ✅ done 2026-12-18

- Prometheus metrics: ingest rate and duplicates, outbox lag (oldest unpublished age), publish latency, consumer lag
  per partition, processing duration histograms, retries, DLQ count.
- OpenTelemetry Collector in front of Jaeger/Tempo; trace ↔ metrics exemplars if cheap.
- Grafana dashboards as code (provisioned JSON), a few alert rules.

**Demo:** Grafana dashboard + a full trace screenshot for the README.

Built as planned: metrics in every service (incl. received → applied latency and per-partition consumer lag),
exemplars linking latency panels to Jaeger traces, OTel Collector in front of Jaeger (Tempo not added), one
provisioned dashboard generated from Python, 7 alert rules with `promtool` unit tests. No Alertmanager.

## M5: Kubernetes (~4 days) ✅ done 2026-12-18

- Helm chart for ingest/relay/consumer (+ migrate Job), probes, resources, HPA for the consumer.
- k3s on Teo's VPS; Kafka (Strimzi or single-node StatefulSet) and Postgres (CloudNativePG or a chart),
  sized for the VPS. Secrets as Kubernetes secrets, never in git.
- kube-prometheus-stack (or a light Prometheus + Grafana) on the cluster.

**Demo:** `helm install`, scale consumers, watch partitions rebalance in Grafana.

Done 2026-12-18: chart verified on a local k3s, then installed on the VPS (k3s v1.37.4, node-local registry on
127.0.0.1:5005, nothing public). On the VPS: all pods Ready, 111 tests pass inside the cluster, consumers rescaled
1 → 3 → 2 under load (7,440 webhooks) with zero loss and zero double processing, live sites unaffected.
Chosen: plain StatefulSets for Kafka and Postgres (Strimzi / CloudNativePG cost too much memory on a shared 8 GB
VPS), a light Prometheus + Grafana instead of kube-prometheus-stack.

## M6: Chaos and load (~3-4 days) ✅ done 2026-12-18

- k6 (or Locust) load test: measured events/s and p95 end-to-end latency (webhook received → applied).
- Chaos scripts: kill a consumer mid-batch, replay duplicates, slow downstream, restart Kafka; each ends with a
  check that `count(applied) == count(unique events)` (zero loss, zero double processing).
- README: architecture diagram, Grafana/trace screenshots, chaos section, load-test numbers.

**Done when** the README has real numbers and screenshots. Only then does the CV bullet get written.

Done 2026-12-18 on the VPS cluster: k6 load (sustained 75 events/s with end-to-end p95 0.54 s; ceiling ~80/s on
2 vCPU with 3 partitions) and five chaos scenarios with real `kill -9`s (consumer, relay, Kafka), duplicate
deliveries plus a Kafka replay, and a slow, failing ERP: all pass the zero-loss / zero-double check. Numbers,
screenshots and the architecture diagram are in the README.
