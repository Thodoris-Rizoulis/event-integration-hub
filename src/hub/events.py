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
    """Stripe event object: {id: evt_..., type, created, data: {object: {id, object, ...}}}.

    A few Stripe objects have no id (e.g. `balance`): the object type alone is the subject then."""
    event_key = str(_require(body, "id"))
    obj = (body.get("data") or {}).get("object") or {}
    if not obj.get("id") and not obj.get("object"):
        raise InvalidWebhook("missing field: data.object.id")
    subject = f"{obj.get('object', 'object')}:{obj['id']}" if obj.get("id") else str(obj["object"])
    created = body.get("created")
    occurred = datetime.fromtimestamp(int(created), UTC) if created else datetime.now(UTC)
    return Event(
        event_id=make_event_id("stripe", event_key),
        source="stripe",
        type=str(_require(body, "type")),
        subject=subject,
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


# --- Polled sources (the pollers build events from API objects) --------------------------------------------------


def gmail_message_event(message: dict[str, Any], mailbox: str) -> Event:
    """Gmail `users.messages.get` (format=metadata) -> message.added event; one entity per thread."""
    headers = {h["name"].lower(): h["value"] for h in (message.get("payload") or {}).get("headers", [])}
    key = f"{mailbox}:{message['id']}"
    return Event(
        event_id=make_event_id("gmail", key),
        source="gmail",
        type="message.added",
        subject=f"thread:{message['threadId']}",
        idempotency_key=key,
        occurred_at=datetime.fromtimestamp(int(message["internalDate"]) / 1000, UTC),
        data={
            "id": message["id"],
            "thread_id": message["threadId"],
            "label_ids": message.get("labelIds", []),
            "from": headers.get("from"),
            "subject": headers.get("subject"),
            "snippet": message.get("snippet", ""),
            "mailbox": mailbox,
        },
    )


def erp_order_event(order: dict[str, Any]) -> Event:
    """ERP order row -> order.created / order.updated; one event per order version."""
    key = f"order:{order['id']}:v{order['version']}"
    updated = datetime.fromisoformat(order["updated_at"])
    return Event(
        event_id=make_event_id("erp", key),
        source="erp",
        type="order.created" if order["version"] == 1 else "order.updated",
        subject=f"order:{order['id']}",
        idempotency_key=key,
        occurred_at=updated if updated.tzinfo else updated.replace(tzinfo=UTC),
        data=order,
    )


NORMALIZERS: dict[str, Normalizer] = {
    "stripe": normalize_stripe,
    "generic": normalize_generic,
}
