"""Failure routing: in-place retries, retry topic, DLQ, and the downstream ERP with idempotency keys."""

from datetime import UTC, datetime

import httpx
import pytest

from hub import erp_mock
from hub.consumer import (
    H_ATTEMPT,
    H_ERROR_TYPE,
    H_NOT_BEFORE,
    H_ORIGINAL_OFFSET,
    EventProcessor,
    MessageHandler,
    RetryPolicy,
)
from hub.erp import ErpClient
from hub.errors import PermanentError, TransientError
from hub.telemetry import headers_from_kafka
from tests.conftest import ForwardRecorder, Record, SleepRecorder, encoded, make_event

NOW = 1_800_000_000.0
RETRY, DLQ = "events.v1.retry", "events.v1.dlq"


@pytest.fixture(autouse=True)
def no_jitter(monkeypatch):
    # uniform(a, b) -> b: deterministic, maximum backoff
    monkeypatch.setattr("hub.consumer.random.uniform", lambda a, b: b)


class AlwaysFails(EventProcessor):
    def __init__(self, pool, exc: Exception):
        super().__init__(pool, "entity-sync")
        self.exc = exc
        self.calls = 0

    async def process(self, event):
        self.calls += 1
        raise self.exc


def make_handler(processor, forward=None, sleep=None, **policy) -> MessageHandler:
    return MessageHandler(processor, forward or ForwardRecorder(), RetryPolicy(**policy), RETRY, DLQ,
                          sleep=sleep or SleepRecorder(), clock=lambda: NOW)


async def test_transient_failure_goes_to_retry_topic_after_in_place_attempts(pool):
    proc = AlwaysFails(pool, TransientError("erp 503"))
    forward, sleep = ForwardRecorder(), SleepRecorder()
    handler = make_handler(proc, forward, sleep, in_place_attempts=3, in_place_base_s=0.1, base_s=2.0)
    value = encoded(make_event())
    assert await handler.handle(Record(value, offset=41)) == "retry"
    assert proc.calls == 3
    assert sleep.calls == [0.1, 0.2]  # backoff between in-place attempts
    [(topic, key, sent_value, headers)] = forward.sent
    h = headers_from_kafka(headers)
    assert topic == RETRY
    assert (key, sent_value) == (b"generic|customer:c1", value)  # unchanged message
    assert h[H_ATTEMPT] == "1"
    assert int(h[H_NOT_BEFORE]) == int((NOW + 2.0) * 1000)
    assert h[H_ERROR_TYPE] == "TransientError"
    assert h[H_ORIGINAL_OFFSET] == "41"


async def test_retry_topic_message_waits_until_not_before(pool):
    sleep = SleepRecorder()
    handler = make_handler(EventProcessor(pool, "entity-sync"), sleep=sleep)
    headers = [(H_ATTEMPT, b"1"), (H_NOT_BEFORE, str(int((NOW + 5) * 1000)).encode())]
    assert await handler.handle(Record(encoded(make_event()), topic=RETRY, headers=headers)) == "applied"
    assert sleep.calls == [5.0]


async def test_redeliveries_exhausted_goes_to_dlq_keeping_origin(pool):
    proc = AlwaysFails(pool, RuntimeError("bug"))
    forward = ForwardRecorder()
    handler = make_handler(proc, forward, max_redeliveries=3)
    headers = [(H_ATTEMPT, b"3"), (H_ORIGINAL_OFFSET, b"7")]
    assert await handler.handle(Record(encoded(make_event()), topic=RETRY, offset=99, headers=headers)) == "dlq"
    [(topic, _, _, out)] = forward.sent
    h = headers_from_kafka(out)
    assert topic == DLQ
    assert h[H_ORIGINAL_OFFSET] == "7"  # first origin wins, not the retry topic offset
    assert h[H_ERROR_TYPE] == "RuntimeError"


async def test_permanent_error_goes_straight_to_dlq(pool):
    proc = AlwaysFails(pool, PermanentError("erp 422"))
    forward = ForwardRecorder()
    assert await make_handler(proc, forward).handle(Record(encoded(make_event()))) == "dlq"
    assert proc.calls == 1
    assert [t for t, *_ in forward.sent] == [DLQ]


async def test_forward_failure_raises_so_offset_is_not_committed(pool):
    proc = AlwaysFails(pool, PermanentError("bad"))
    with pytest.raises(ConnectionError):
        await make_handler(proc, ForwardRecorder(fail=True)).handle(Record(encoded(make_event())))


async def test_event_recovers_through_retry_topic_and_is_applied_once(pool):
    """Fails 4 times (3 in place + 1st redelivery attempt partly), then succeeds via the retry topic."""
    calls = {"n": 0}

    class FailsFourTimes(EventProcessor):
        async def _apply(self, conn, event):
            calls["n"] += 1
            if calls["n"] <= 4:
                raise TransientError("down")
            await super()._apply(conn, event)

    forward = ForwardRecorder()
    handler = make_handler(FailsFourTimes(pool, "entity-sync"), forward)
    assert await handler.handle(Record(encoded(make_event()))) == "retry"
    [retry_record] = forward.as_records(RETRY)
    assert await handler.handle(retry_record) == "applied"
    # A duplicate copy of the retry message (crash before commit) changes nothing:
    assert await handler.handle(retry_record) == "duplicate"
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT applied_events FROM entity_state") == 1


# --- downstream ERP (the real mock app, in process) -----------------------------------------------------------


@pytest.fixture
async def erp():
    app = erp_mock.create_app(erp_mock.Faults())
    client = ErpClient("http://erp", transport=httpx.ASGITransport(app=app))
    yield client, app.state.erp
    await client.close()


def customer_event(key="k1", customer="c1", occurred=None):
    return make_event(key=key, subject=f"customer:{customer}", occurred=occurred, data={"email": "x@example.com"})


async def test_erp_outage_then_recovery_applies_once_downstream(pool, erp):
    client, erp_state = erp
    erp_state.faults.customers["c1"] = erp_mock.CustomerFault(status=503, times=4)
    forward = ForwardRecorder()
    handler = make_handler(EventProcessor(pool, "entity-sync", client), forward)
    ev = customer_event()
    assert await handler.handle(Record(encoded(ev))) == "retry"
    async with pool.acquire() as conn:  # nothing half-applied while the ERP is down
        assert await conn.fetchval("SELECT count(*) FROM entity_state") == 0
        assert await conn.fetchval("SELECT count(*) FROM processed_events") == 0
    assert await handler.handle(forward.as_records(RETRY)[0]) == "applied"
    assert erp_state.applies == {str(ev.event_id): 1}
    assert erp_state.customers["c1"] == {"email": "x@example.com"}


async def test_crash_after_erp_success_is_replayed_by_erp_not_applied_twice(pool, erp):
    client, erp_state = erp

    class CrashAfterErp(EventProcessor):
        async def _apply(self, conn, event):
            await super()._apply(conn, event)  # ERP call succeeded
            raise RuntimeError("crash before our commit")

    ev = customer_event()
    with pytest.raises(RuntimeError):
        await CrashAfterErp(pool, "entity-sync", client).process(ev)
    assert await EventProcessor(pool, "entity-sync", client).process(ev) is True
    assert erp_state.applies == {str(ev.event_id): 1}  # second call answered from the ERP's idempotency store
    assert erp_state.requests == 2


async def test_erp_4xx_is_permanent_and_dead_lettered(pool, erp):
    client, erp_state = erp
    erp_state.faults.customers["c1"] = erp_mock.CustomerFault(status=422)
    forward = ForwardRecorder()
    handler = make_handler(EventProcessor(pool, "entity-sync", client), forward)
    assert await handler.handle(Record(encoded(customer_event()))) == "dlq"
    assert erp_state.requests == 1  # no retries for a permanent error


async def test_stale_event_is_not_pushed_downstream(pool, erp):
    client, erp_state = erp
    p = EventProcessor(pool, "entity-sync", client)
    await p.process(customer_event("new", occurred=datetime(2026, 12, 2, tzinfo=UTC)))
    await p.process(customer_event("old", occurred=datetime(2026, 12, 1, tzinfo=UTC)))
    assert erp_state.requests == 1


async def test_non_customer_events_skip_erp(pool, erp):
    client, erp_state = erp
    await EventProcessor(pool, "entity-sync", client).process(make_event(subject="order:1"))
    assert erp_state.requests == 0
