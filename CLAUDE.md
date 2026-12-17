# CLAUDE.md: event-integration-hub

Personal learning/portfolio project by Thodoris (Teo) Rizoulis. Teo writes in Greek; answer in Greek. Code, docs and commits in English.

**Idea card (source of truth for scope):** `C:\Users\theor\Projects\freelance\growth\ideas\event-integration-hub.md`
Career HQ (job search, skill gaps, CV) lives in `C:\Users\theor\Projects\freelance`: read it, don't build there.

## Goal
Webhooks and pollers from external systems (Stripe, Gmail, an ERP mock) -> normalized events -> consumers that sync data,
with zero loss and zero double processing, fully observable, running on Kubernetes.

## Gaps this project must close (each needs real, demonstrable code)
- Python **asyncio** (workers, FastAPI ingest)
- Messaging & reliability: Kafka or NATS JetStream, transactional outbox, idempotency keys, retries with backoff, DLQ, backpressure
- Observability: OpenTelemetry traces, Prometheus metrics, Grafana dashboards
- Kubernetes: k3s + Helm (on Teo's VPS)
- Load testing: k6 or Locust, with measured events/s and p95

## Decided
- Language: **Python 3.12 + asyncio** (not Node), to close the asyncio gap too.
- Estimate ~3-4 weeks part-time. Work in small, demoable milestones.

## Definition of done (from the card)
README with architecture diagram, Grafana/trace screenshots, a "chaos" section (kill a consumer mid-batch, replay duplicates,
slow downstream -> zero loss, zero double processing) and load-test numbers. Only then does it go into the CV.

## Rules
- Repo is private on GitHub (`Thodoris-Rizoulis/event-integration-hub`). Ask Teo before making it public.
- Never commit secrets (.env, keys, kubeconfig). Use .env.example.
- Truthful claims only: the CV bullet is written from what the code actually does.
