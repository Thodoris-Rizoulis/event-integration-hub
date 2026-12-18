"""Client for the (mock) ERP. Maps HTTP outcomes to TransientError / PermanentError."""

import time
from typing import Any

import httpx

from hub.errors import PermanentError, TransientError
from hub.metrics import ERP_SECONDS, exemplar

_RETRYABLE_4XX = {408, 425, 429}


class ErpClient:
    def __init__(self, base_url: str, timeout_s: float = 5.0, transport: httpx.AsyncBaseTransport | None = None):
        self.http = httpx.AsyncClient(base_url=base_url, timeout=timeout_s, transport=transport)

    async def close(self) -> None:
        await self.http.aclose()

    async def upsert_customer(self, customer_id: str, data: dict[str, Any], idempotency_key: str) -> dict:
        started = time.perf_counter()
        outcome = "transient"
        try:
            result = await self._upsert(customer_id, data, idempotency_key)
            outcome = "ok"
            return result
        except PermanentError:
            outcome = "permanent"
            raise
        finally:
            ERP_SECONDS.labels(outcome).observe(time.perf_counter() - started, exemplar=exemplar())

    async def _upsert(self, customer_id: str, data: dict[str, Any], idempotency_key: str) -> dict:
        try:
            resp = await self.http.put(
                f"/customers/{customer_id}", json=data, headers={"Idempotency-Key": idempotency_key}
            )
        except httpx.TimeoutException as exc:
            raise TransientError(f"erp timeout: {exc!r}") from exc
        except httpx.TransportError as exc:
            raise TransientError(f"erp unreachable: {exc!r}") from exc
        if resp.status_code >= 500 or resp.status_code in _RETRYABLE_4XX:
            raise TransientError(f"erp {resp.status_code}: {resp.text[:200]}")
        if resp.status_code >= 400:
            raise PermanentError(f"erp {resp.status_code}: {resp.text[:200]}")
        return resp.json()
