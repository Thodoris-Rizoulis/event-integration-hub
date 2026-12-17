"""DLQ replay: selection, header handling, and replay (even repeated) is applied once."""

from hub.consumer import H_ATTEMPT, H_ERROR_TYPE, H_NOT_BEFORE, EventProcessor, MessageHandler, RetryPolicy
from hub.dlq import H_REPLAYED_FROM, DeadLetter, replay, select
from hub.telemetry import headers_from_kafka
from tests.conftest import ForwardRecorder, SleepRecorder, encoded, make_event


def letter(ev, offset=0, error_type="TransientError") -> DeadLetter:
    return DeadLetter(
        topic="events.v1.dlq", partition=1, offset=offset, key=ev.kafka_key.encode(), value=encoded(ev),
        headers={H_ATTEMPT: "3", H_ERROR_TYPE: error_type, H_NOT_BEFORE: "1", "traceparent": "00-abc-def-01"},
    )


def test_select_by_event_id_error_type_or_all():
    a, b = make_event(key="a"), make_event(key="b")
    letters = [letter(a, 0, "TransientError"), letter(b, 1, "PermanentError"), DeadLetter("t", 0, 2, None, b"x", {})]
    assert [d.offset for d in select(letters, event_ids=[str(a.event_id)])] == [0]
    assert [d.offset for d in select(letters, error_type="PermanentError")] == [1]
    assert len(select(letters, everything=True)) == 3
    assert select(letters) == []
    assert letters[2].event_id is None  # poison message has no event id


async def test_replay_resets_retry_headers_and_keeps_trace():
    ev = make_event()
    forward = ForwardRecorder()
    assert await replay([letter(ev, 5)], forward, "events.v1") == 1
    [(topic, key, value, headers)] = forward.sent
    h = headers_from_kafka(headers)
    assert (topic, key, value) == ("events.v1", ev.kafka_key.encode(), encoded(ev))
    assert H_ATTEMPT not in h and H_NOT_BEFORE not in h  # fresh retry budget, no delay
    assert h["traceparent"] == "00-abc-def-01"
    assert h[H_REPLAYED_FROM] == "events.v1.dlq:1:5"


async def test_replaying_twice_is_applied_once(pool):
    ev = make_event()
    forward = ForwardRecorder()
    await replay([letter(ev)], forward, "events.v1")
    await replay([letter(ev)], forward, "events.v1")
    handler = MessageHandler(EventProcessor(pool, "entity-sync"), ForwardRecorder(), RetryPolicy(),
                             "events.v1.retry", "events.v1.dlq", sleep=SleepRecorder())
    outcomes = [await handler.handle(r) for r in forward.as_records()]
    assert outcomes == ["applied", "duplicate"]
