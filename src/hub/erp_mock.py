"""Mock ERP: an idempotent downstream API with fault injection.

PUT /customers/{id} needs an Idempotency-Key header. A known key gets the stored response back
(`Idempotent-Replayed: true`) without applying again; concurrent requests with the same key share one result;
failed responses are not stored, so a retry with the same key can still succeed.

Orders (polled by the hub): GET /orders?updated_after=<iso>&after_id=<id>&limit=N returns orders in
(updated_at, id) order strictly after that cursor (keyset pagination: equal timestamps are not skipped).
POST /admin/orders creates or updates orders (version + 1, updated_at = now unless given).

Faults (env or POST /admin/faults): latency_ms, failure_rate (0..1, answers 503), and per-customer faults
{"cus_x": {"status": 503, "times": 2}} (times = null means forever).
State is in memory: the mock runs as a single replica.
"""

import asyncio
import os
import random
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel


class CustomerFault(BaseModel):
    status: int = 503
    times: int | None = None  # None = always


class OrderChange(BaseModel):
    id: str | None = None  # None = new order(s)
    status: str = "open"
    total: float = 0.0
    updated_at: datetime | None = None  # tests can force equal timestamps
    count: int = 1  # with id=None: create this many orders


class Faults(BaseModel):
    latency_ms: int = 0
    failure_rate: float = 0.0
    customers: dict[str, CustomerFault] = {}


@dataclass
class ErpState:
    faults: Faults
    customers: dict[str, dict[str, Any]] = field(default_factory=dict)
    responses: dict[str, tuple[int, dict]] = field(default_factory=dict)  # idempotency key -> stored response
    inflight: dict[str, asyncio.Future] = field(default_factory=dict)
    applies: dict[str, int] = field(default_factory=dict)  # idempotency key -> times applied (must stay 1)
    requests: int = 0
    orders: dict[str, dict[str, Any]] = field(default_factory=dict)
    next_order: int = field(default_factory=lambda: int(time.time()))  # restart-safe ids (no reuse)


def create_app(faults: Faults | None = None) -> FastAPI:
    app = FastAPI(title="mock ERP")
    state = ErpState(
        faults=faults
        or Faults(
            latency_ms=int(os.getenv("ERP_LATENCY_MS", "0")),
            failure_rate=float(os.getenv("ERP_FAILURE_RATE", "0")),
        )
    )
    app.state.erp = state

    def injected_fault(customer_id: str) -> int | None:
        rule = state.faults.customers.get(customer_id)
        if rule is not None:
            if rule.times is None:
                return rule.status
            if rule.times > 0:
                rule.times -= 1
                return rule.status
        if state.faults.failure_rate and random.random() < state.faults.failure_rate:
            return 503
        return None

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.put("/customers/{customer_id}")
    async def upsert_customer(
        customer_id: str, request: Request, idempotency_key: str | None = Header(default=None)
    ) -> JSONResponse:
        state.requests += 1
        if not idempotency_key:
            raise HTTPException(400, "Idempotency-Key header required")
        if idempotency_key in state.responses:
            status, body = state.responses[idempotency_key]
            return JSONResponse(body, status, headers={"Idempotent-Replayed": "true"})
        if idempotency_key in state.inflight:  # same key in flight: wait for and share its result
            status, body = await asyncio.shield(state.inflight[idempotency_key])
            return JSONResponse(body, status, headers={"Idempotent-Replayed": "true"})

        future: asyncio.Future = asyncio.get_running_loop().create_future()
        state.inflight[idempotency_key] = future
        try:
            payload = await request.json()
            if state.faults.latency_ms:
                await asyncio.sleep(state.faults.latency_ms / 1000)
            fault = injected_fault(customer_id)
            if fault is not None:
                result = (fault, {"error": "injected fault"})
            else:
                state.customers[customer_id] = payload
                state.applies[idempotency_key] = state.applies.get(idempotency_key, 0) + 1
                result = (200, {"customer_id": customer_id, "status": "synced"})
                state.responses[idempotency_key] = result  # only successes are stored
            future.set_result(result)
            return JSONResponse(result[1], result[0])
        except BaseException as exc:
            future.set_exception(exc)
            future.exception()  # mark retrieved
            raise
        finally:
            state.inflight.pop(idempotency_key, None)

    def order_json(order: dict[str, Any]) -> dict[str, Any]:
        return {**order, "updated_at": order["updated_at"].isoformat()}

    @app.get("/orders")
    async def list_orders(updated_after: datetime | None = None, after_id: str = "",
                          limit: int = Query(100, ge=1, le=1000)) -> dict:
        state.requests += 1
        if state.faults.latency_ms:
            await asyncio.sleep(state.faults.latency_ms / 1000)
        if state.faults.failure_rate and random.random() < state.faults.failure_rate:
            raise HTTPException(503, "injected fault")
        ordered = sorted(state.orders.values(), key=lambda o: (o["updated_at"], o["id"]))
        if updated_after is not None:
            if updated_after.tzinfo is None:
                updated_after = updated_after.replace(tzinfo=UTC)
            ordered = [o for o in ordered if (o["updated_at"], o["id"]) > (updated_after, after_id)]
        page = ordered[:limit]
        return {"orders": [order_json(o) for o in page], "has_more": len(ordered) > limit}

    @app.post("/admin/orders")
    async def change_orders(change: OrderChange) -> dict:
        ids = [change.id] if change.id else []
        if not ids:
            for _ in range(change.count):
                state.next_order += 1
                ids.append(f"ord_{state.next_order}")
        out = []
        for order_id in ids:
            old = state.orders.get(order_id)
            order = {
                "id": order_id,
                "status": change.status,
                "total": change.total,
                "version": (old["version"] + 1) if old else 1,
                "updated_at": change.updated_at or datetime.now(UTC),
            }
            state.orders[order_id] = order
            out.append(order_json(order))
        return {"orders": out}

    @app.get("/customers/{customer_id}")
    async def get_customer(customer_id: str) -> dict:
        if customer_id not in state.customers:
            raise HTTPException(404)
        return state.customers[customer_id]

    @app.get("/admin/applies/{idempotency_key}")
    async def applies(idempotency_key: str) -> dict:
        return {"idempotency_key": idempotency_key, "applies": state.applies.get(idempotency_key, 0)}

    @app.get("/admin/stats")
    async def stats() -> dict:
        return {
            "requests": state.requests,
            "customers": len(state.customers),
            "keys": len(state.applies),
            "max_applies_per_key": max(state.applies.values(), default=0),
            "faults": state.faults.model_dump(),
        }

    @app.post("/admin/faults")
    async def set_faults(faults: Faults) -> dict:
        state.faults = faults
        return faults.model_dump()

    @app.put("/admin/faults/customers/{customer_id}")
    async def set_customer_fault(customer_id: str, fault: CustomerFault) -> dict:
        state.faults.customers[customer_id] = fault
        return fault.model_dump()

    @app.delete("/admin/faults/customers/{customer_id}")
    async def clear_customer_fault(customer_id: str) -> dict:
        state.faults.customers.pop(customer_id, None)
        return {"cleared": customer_id}

    return app


app = create_app()


def build() -> FastAPI:
    """uvicorn --factory entry point: the mock with tracing, so the downstream side shows up in the trace."""
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    from hub.telemetry import setup_telemetry

    setup_telemetry("erp-mock")
    traced = create_app()
    # /orders is the poller's feed, read every few seconds: tracing it would add a root trace per poll.
    FastAPIInstrumentor.instrument_app(traced, excluded_urls="healthz,admin,orders")
    return traced
