"""Event envelope (v1) and per-source normalizers."""

import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field

# Fixed namespace: event_id = uuid5(NS, "source:idempotency_key") is the same in every service, every time.
EVENT_NAMESPACE = uuid.UUID("6f1d3c2e-8a4b-4c8e-9d0a-5b7e1f2a3c4d")


def make_event_id(source: str, idempotency_key: str) -> uuid.UUID:
    return uuid.uuid5(EVENT_NAMESPACE, f"{source}:{idempotency_key}")


class Event(BaseModel):
    event_id: uuid.UUID
    source: str
    type: str
    subject: str
    idempotency_key: str
    occurred_at: datetime
    received_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    schema_version: int = 1
    data: dict[str, Any]

    @property
    def kafka_key(self) -> str:
        # Same entity -> same partition -> ordered.
        return f"{self.source}|{self.subject}"


class InvalidWebhook(ValueError):
    """The payload cannot be normalized (client error, 4xx)."""


Normalizer = Callable[[Mapping[str, str], dict[str, Any]], Event]


def _require(body: dict[str, Any], key: str) -> Any:
    value = body.get(key)
    if value in (None, ""):
        raise InvalidWebhook(f"missing field: {key}")
    return value


def normalize_stripe(headers: Mapping[str, str], body: dict[str, Any]) -> Event:
    """Stripe event object: {id: evt_..., type, created, data: {object: {id, object, ...}}}."""
    event_key = str(_require(body, "id"))
    obj = (body.get("data") or {}).get("object") or {}
    if not obj.get("id"):
        raise InvalidWebhook("missing field: data.object.id")
    created = body.get("created")
    occurred = datetime.fromtimestamp(int(created), UTC) if created else datetime.now(UTC)
    return Event(
        event_id=make_event_id("stripe", event_key),
        source="stripe",
        type=str(_require(body, "type")),
        subject=f"{obj.get('object', 'object')}:{obj['id']}",
        idempotency_key=event_key,
        occurred_at=occurred,
        data=obj,
    )


def normalize_generic(headers: Mapping[str, str], body: dict[str, Any]) -> Event:
    """Any system: Idempotency-Key header (or body.id), body.type, body.subject, optional body.occurred_at."""
    key = headers.get("idempotency-key") or body.get("id")
    if not key:
        raise InvalidWebhook("missing Idempotency-Key header or body.id")
    occurred_raw = body.get("occurred_at")
    try:
        occurred = datetime.fromisoformat(occurred_raw) if occurred_raw else datetime.now(UTC)
    except ValueError as exc:
        raise InvalidWebhook("occurred_at is not ISO-8601") from exc
    if occurred.tzinfo is None:
        occurred = occurred.replace(tzinfo=UTC)
    return Event(
        event_id=make_event_id("generic", str(key)),
        source="generic",
        type=str(_require(body, "type")),
        subject=str(_require(body, "subject")),
        idempotency_key=str(key),
        occurred_at=occurred,
        data=body.get("data") or {},
    )


NORMALIZERS: dict[str, Normalizer] = {
    "stripe": normalize_stripe,
    "generic": normalize_generic,
}
