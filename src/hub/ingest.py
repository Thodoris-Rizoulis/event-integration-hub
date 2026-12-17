"""Webhook ingest: FastAPI (async). Writes raw webhook + outbox event in one transaction, then answers."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from opentelemetry import trace

from hub.db import create_pool
from hub.events import NORMALIZERS, InvalidWebhook
from hub.outbox import record_webhook
from hub.telemetry import current_trace_headers, setup_telemetry, shutdown_telemetry

log = logging.getLogger(__name__)
tracer = trace.get_tracer("hub.ingest")

# Headers worth keeping with the raw webhook; never store auth headers.
_DROP_HEADERS = {"authorization", "cookie"}


def create_app(dsn: str | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.pool = await create_pool(dsn)
        try:
            yield
        finally:
            await app.state.pool.close()

    app = FastAPI(title="event-integration-hub ingest", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz(request: Request) -> dict:
        async with request.app.state.pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ok"}

    @app.post("/webhooks/{source}")
    async def receive_webhook(source: str, request: Request) -> JSONResponse:
        normalize = NORMALIZERS.get(source)
        if normalize is None:
            raise HTTPException(404, f"unknown source: {source}")
        try:
            body = await request.json()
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
    app = create_app()
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(app, excluded_urls="healthz")
    app.router.on_shutdown.append(shutdown_telemetry)
    return app
