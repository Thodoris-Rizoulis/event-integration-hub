"""Webhook ingest: FastAPI (async). Writes raw webhook + outbox event in one transaction, then answers.

When the outbox lags (relay or Kafka behind), it sheds load with `503 Retry-After` before writing anything.
"""

import json
import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from opentelemetry import trace
from prometheus_client import REGISTRY
from prometheus_client.exposition import choose_encoder

from hub.backpressure import Limits, OutboxMonitor
from hub.config import get_settings
from hub.db import create_pool
from hub.events import NORMALIZERS, InvalidWebhook
from hub.metrics import INGEST_SECONDS, WEBHOOKS
from hub.outbox import record_webhook
from hub.signing import DEFAULT_TOLERANCE_S, SIGNATURE_HEADERS, InvalidSignature, verify
from hub.telemetry import current_trace_headers, quiet, setup_telemetry, shutdown_telemetry

log = logging.getLogger(__name__)
tracer = trace.get_tracer("hub.ingest")

# Headers worth keeping with the raw webhook; never store auth headers.
_DROP_HEADERS = {"authorization", "cookie"}


def create_app(
    dsn: str | None = None,
    secrets: dict[str, str] | None = None,
    tolerance_s: int = DEFAULT_TOLERANCE_S,
    limits: Limits | None = None,
    retry_after_s: int = 5,
) -> FastAPI:
    """`secrets` maps source -> webhook secret; a source with a secret only accepts signed requests.
    `limits`: outbox lag above which requests get 503 (None = never shed load)."""
    secrets = {k: v for k, v in (secrets or {}).items() if v}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.pool = await create_pool(dsn)
        app.state.monitor = OutboxMonitor(app.state.pool, limits) if limits else None
        try:
            yield
        finally:
            await app.state.pool.close()

    app = FastAPI(title="event-integration-hub ingest", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz(request: Request) -> dict:
        with quiet():
            async with request.app.state.pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics(request: Request) -> Response:
        # OpenMetrics when Prometheus asks for it (needed for exemplars), classic text format otherwise
        encoder, content_type = choose_encoder(request.headers.get("accept", ""))
        return Response(encoder(REGISTRY), media_type=content_type)

    @app.post("/webhooks/{source}")
    async def receive_webhook(source: str, request: Request) -> JSONResponse:
        if source not in NORMALIZERS:
            WEBHOOKS.labels("unknown", "unknown_source").inc()  # don't let arbitrary paths create label values
            raise HTTPException(404, f"unknown source: {source}")
        started = time.perf_counter()
        try:
            response = await handle(source, request)
        except HTTPException as exc:
            WEBHOOKS.labels(source, "invalid_signature" if exc.status_code == 401 else "invalid").inc()
            raise
        finally:
            INGEST_SECONDS.labels(source).observe(time.perf_counter() - started)
        return response

    async def handle(source: str, request: Request) -> JSONResponse:
        normalize = NORMALIZERS[source]
        raw = await request.body()
        secret = secrets.get(source)
        if secret:
            try:
                verify(secret, raw, request.headers.get(SIGNATURE_HEADERS[source]), tolerance_s)
            except InvalidSignature as exc:
                log.warning("rejected %s webhook: %s", source, exc)
                raise HTTPException(401, "invalid signature") from None
        monitor: OutboxMonitor | None = request.app.state.monitor
        if monitor is not None and (lag := await monitor.overloaded()):
            log.warning("shedding %s webhook: outbox backlog %d, oldest %.1fs", source, lag.backlog, lag.oldest_age_s)
            trace.get_current_span().set_attribute("ingest.shed", True)
            WEBHOOKS.labels(source, "shed").inc()
            return JSONResponse(
                {"error": "backpressure", "backlog": lag.backlog, "oldest_age_s": round(lag.oldest_age_s, 1)},
                status_code=503,
                headers={"Retry-After": str(retry_after_s)},
            )
        try:
            body = json.loads(raw)
        except ValueError:
            raise HTTPException(400, "body is not JSON") from None
        if not isinstance(body, dict):
            raise HTTPException(400, "body must be a JSON object")
        headers = {k.lower(): v for k, v in request.headers.items() if k.lower() not in _DROP_HEADERS}
        try:
            event = normalize(headers, body)
        except InvalidWebhook as exc:
            raise HTTPException(422, str(exc)) from None

        span = trace.get_current_span()
        span.set_attribute("event.id", str(event.event_id))
        span.set_attribute("event.source", event.source)
        span.set_attribute("event.type", event.type)

        is_new = await record_webhook(request.app.state.pool, event, headers, body, current_trace_headers())
        span.set_attribute("event.duplicate", not is_new)
        WEBHOOKS.labels(source, "accepted" if is_new else "duplicate").inc()
        # 202: accepted for async processing. 200 on a duplicate: the sender should stop retrying either way.
        return JSONResponse(
            {"event_id": str(event.event_id), "duplicate": not is_new},
            status_code=202 if is_new else 200,
        )

    return app


def build() -> FastAPI:
    """Entry point for uvicorn --factory."""
    logging.basicConfig(level=logging.INFO)
    setup_telemetry("hub-ingest")
    settings = get_settings()
    missing = [src for src, secret in settings.webhook_secrets.items() if not secret]
    if missing and settings.require_signatures:
        raise RuntimeError(f"no webhook secret for {missing}; set HUB_<SOURCE>_WEBHOOK_SECRET "
                           "or HUB_REQUIRE_SIGNATURES=false")
    for src in missing:
        log.warning("signature verification is OFF for source %s", src)
    app = create_app(
        secrets=settings.webhook_secrets,
        tolerance_s=settings.signature_tolerance_s,
        limits=Limits(settings.outbox_max_backlog, settings.outbox_max_age_s, settings.outbox_lag_refresh_s),
        retry_after_s=settings.ingest_retry_after_s,
    )
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(app, excluded_urls="healthz,metrics")
    app.router.on_shutdown.append(shutdown_telemetry)
    return app
