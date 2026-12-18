"""Metrics: each service counts what it does (deltas on the process-wide registry)."""

import asyncio

import httpx
import pytest
from opentelemetry import trace
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags
from prometheus_client import REGISTRY

from hub import erp_mock, gmail_mock, metrics
from hub.backpressure import Limits
from hub.consumer import EventProcessor
from hub.ingest import create_app
from hub.outbox import record_webhook
from hub.pollers import GmailPoller, run_poller
from hub.relay import Relay
from hub.signing import sign
from tests.conftest import Record, encoded, make_event
from tests.test_consumer import handler_for


def value(name: str, **labels) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
async def client(pool, test_dsn):
    app = create_app(test_dsn, secrets={"stripe": "whsec_m"}, limits=Limits(max_backlog=1, max_age_s=999, refresh_s=0))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
            yield c


async def post(client, body: bytes, secret="whsec_m"):
    return await client.post("/webhooks/stripe", content=body, headers={"stripe-signature": sign(secret, body)})


async def test_ingest_counts_every_outcome_and_serves_metrics(client):
    before = {o: value("hub_webhooks_total", source="stripe", outcome=o)
              for o in ("accepted", "duplicate", "invalid_signature", "invalid", "shed")}
    seconds_before = value("hub_ingest_request_seconds_count", source="stripe")
    body = b'{"id":"evt_m1","type":"customer.updated","data":{"object":{"id":"cus_m","object":"customer"}}}'
    assert (await post(client, body)).status_code == 202
    assert (await post(client, body)).status_code == 200
    assert (await post(client, body, secret="wrong")).status_code == 401
    assert (await post(client, b'{"id":"evt_m2"}')).status_code == 422
    other = b'{"id":"evt_m3","type":"customer.updated","data":{"object":{"id":"cus_n","object":"customer"}}}'
    assert (await post(client, other)).status_code == 202  # backlog is now 2 > 1
    assert (await post(client, b'{"id":"evt_m4"}')).status_code == 503
    after = {o: value("hub_webhooks_total", source="stripe", outcome=o) for o in before}
    assert {o: after[o] - before[o] for o in before} == {
        "accepted": 2, "duplicate": 1, "invalid_signature": 1, "invalid": 1, "shed": 1}
    assert value("hub_ingest_request_seconds_count", source="stripe") - seconds_before == 6

    text = (await client.get("/metrics")).text
    assert "hub_webhooks_total" in text
    om = await client.get("/metrics", headers={"accept": "application/openmetrics-text; version=1.0.0"})
    assert om.headers["content-type"].startswith("application/openmetrics-text")  # needed for exemplars


async def test_unknown_sources_share_one_label_value(client):
    before = value("hub_webhooks_total", source="unknown", outcome="unknown_source")
    for path in ("a", "b", "c"):
        assert (await client.post(f"/webhooks/{path}", json={})).status_code == 404
    assert value("hub_webhooks_total", source="unknown", outcome="unknown_source") - before == 3


async def test_consumer_counts_outcomes_and_end_to_end_latency(pool):
    handler = handler_for(EventProcessor(pool, "entity-sync"))
    applied = value("hub_consumer_events_total", topic="events.v1", outcome="applied")
    dup = value("hub_consumer_events_total", topic="events.v1", outcome="duplicate")
    dlq = value("hub_dlq_messages_total", error_type="PoisonMessage")
    e2e = value("hub_end_to_end_seconds_count", source="generic")
    ev = make_event()
    await handler.handle(Record(encoded(ev)))
    await handler.handle(Record(encoded(ev)))
    await handler.handle(Record(b"not json"))
    assert value("hub_consumer_events_total", topic="events.v1", outcome="applied") - applied == 1
    assert value("hub_consumer_events_total", topic="events.v1", outcome="duplicate") - dup == 1
    assert value("hub_dlq_messages_total", error_type="PoisonMessage") - dlq == 1
    assert value("hub_end_to_end_seconds_count", source="generic") - e2e == 1  # only applied events count


async def test_relay_counts_published_rows_and_outbox_delay(pool):
    for i in range(3):
        await record_webhook(pool, make_event(key=f"r{i}", subject=f"customer:r{i}"), {}, {}, {})
    published = value("hub_relay_published_total")
    delays = value("hub_outbox_publish_delay_seconds_count")

    async def publish(rows):
        pass

    assert await Relay(pool, publish, 10).run_once() == 3
    assert value("hub_relay_published_total") - published == 3
    assert value("hub_outbox_publish_delay_seconds_count") - delays == 3
    assert value("hub_relay_batch_size") == 10


async def test_poller_counts_polls_and_marks_last_success(pool):
    app = gmail_mock.create_app(gmail_mock.Faults())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gmail") as gmail:
        await gmail.post("/admin/messages", json={"count": 2})
        ok = value("hub_poller_polls_total", poller="gmail:me", outcome="ok")
        stop = asyncio.Event()

        async def sleep(_):
            stop.set()

        await run_poller(GmailPoller(pool, gmail), stop, sleep=sleep)
    assert value("hub_poller_polls_total", poller="gmail:me", outcome="ok") - ok == 1
    assert value("hub_poller_last_success_timestamp_seconds", poller="gmail:me") > 0


async def test_erp_client_latency_by_outcome():
    from hub.erp import ErpClient
    from hub.errors import PermanentError

    app = erp_mock.create_app(erp_mock.Faults(customers={"cus_bad": erp_mock.CustomerFault(status=404)}))
    erp = ErpClient("http://erp", transport=httpx.ASGITransport(app=app))
    ok = value("hub_erp_request_seconds_count", outcome="ok")
    perm = value("hub_erp_request_seconds_count", outcome="permanent")
    await erp.upsert_customer("cus_ok", {}, "k-ok")
    with pytest.raises(PermanentError):
        await erp.upsert_customer("cus_bad", {}, "k-bad")
    await erp.close()
    assert value("hub_erp_request_seconds_count", outcome="ok") - ok == 1
    assert value("hub_erp_request_seconds_count", outcome="permanent") - perm == 1


def test_exemplar_is_the_current_trace_id():
    assert metrics.exemplar() is None  # tracing off: no exemplar
    ctx = SpanContext(trace_id=0x4BF92F3577B34DA6A3CE929D0E0E4736, span_id=0x00F067AA0BA902B7, is_remote=False,
                      trace_flags=TraceFlags(TraceFlags.SAMPLED))
    with trace.use_span(NonRecordingSpan(ctx)):  # works with the SDK disabled too (as in the test container)
        assert metrics.exemplar() == {"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"}
