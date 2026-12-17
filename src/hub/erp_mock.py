"""Mock ERP: an idempotent downstream API with fault injection.

PUT /customers/{id} needs an Idempotency-Key header. A known key gets the stored response back
(`Idempotent-Replayed: true`) without applying again; concurrent requests with the same key share one result;
failed responses are not stored, so a retry with the same key can still succeed.

Faults (env or POST /admin/faults): latency_ms, failure_rate (0..1, answers 503), and per-customer faults
{"cus_x": {"status": 503, "times": 2}} (times = null means forever).
State is in memory: the mock runs as a single replica.
"""

import asyncio
import os
import random
from dataclasses import dataclass, field
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel


class CustomerFault(BaseModel):
    status: int = 503
    times: int | None = None  # None = always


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
