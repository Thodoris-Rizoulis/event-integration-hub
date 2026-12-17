import pytest

from hub.events import InvalidWebhook, make_event_id, normalize_generic, normalize_stripe
from tests.conftest import stripe_event


def test_stripe_normalized_with_deterministic_id():
    body = stripe_event("evt_123", customer="cus_9")
    a = normalize_stripe({}, body)
    b = normalize_stripe({}, body)
    assert a.event_id == b.event_id == make_event_id("stripe", "evt_123")
    assert a.subject == "customer:cus_9"
    assert a.kafka_key == "stripe|customer:cus_9"
    assert a.type == "customer.updated"
    assert a.occurred_at.timestamp() == body["created"]


def test_same_key_different_source_gives_different_id():
    assert make_event_id("stripe", "x") != make_event_id("generic", "x")


def test_generic_uses_idempotency_key_header():
    ev = normalize_generic({"idempotency-key": "order-7-v2"}, {"type": "order.paid", "subject": "order:7"})
    assert ev.idempotency_key == "order-7-v2"
    assert ev.occurred_at.tzinfo is not None


@pytest.mark.parametrize(
    "fn,headers,body",
    [
        (normalize_stripe, {}, {"type": "x", "data": {"object": {"id": "c"}}}),  # no id
        (normalize_stripe, {}, {"id": "evt_1", "type": "x", "data": {}}),  # no object id
        (normalize_generic, {}, {"type": "x", "subject": "s"}),  # no key
        (normalize_generic, {"idempotency-key": "k"}, {"subject": "s"}),  # no type
        (normalize_generic, {"idempotency-key": "k"}, {"type": "t", "subject": "s", "occurred_at": "nope"}),
    ],
)
def test_invalid_payloads_rejected(fn, headers, body):
    with pytest.raises(InvalidWebhook):
        fn(headers, body)
