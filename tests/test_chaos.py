"""The chaos verifier: what counts as loss or double processing, and that the SQL counts one run only."""

import json
import uuid
from datetime import UTC, datetime

from hub.chaos import RunCounts, count_run, run_timing

CONSUMER = "entity-sync"


def counts(**kw) -> RunCounts:
    base = dict(run="r", accepted=10, unpublished=0, processed=10, applied=10, erp_max_applies=1, expected=10)
    return RunCounts(**{**base, **kw})


def test_clean_run_has_no_failures():
    c = counts()
    assert c.failures() == []
    assert c.settled()


def test_loss_is_reported():
    c = counts(processed=8, applied=8)
    assert any("lost: 2" in f for f in c.failures())
    assert not c.settled()


def test_double_application_is_reported():
    assert any("applied 11 times" in f for f in counts(applied=11).failures())


def test_erp_double_apply_is_reported():
    assert any("ERP applied a key 2 times" in f for f in counts(erp_max_applies=2).failures())


def test_ingest_loss_against_the_load_generator_is_reported():
    assert any("load generator had 12" in f for f in counts(expected=12).failures())


def test_unpublished_is_not_settled():
    c = counts(unpublished=3)
    assert not c.settled()
    assert any("unpublished" in f for f in c.failures())


async def _add(pool, run: str, n: int, customer: str, published: bool = True, processed: bool = True) -> None:
    event_id = uuid.uuid4()
    await pool.execute(
        "INSERT INTO outbox (event_id, source, idempotency_key, kafka_key, payload, published_at) "
        "VALUES ($1, 'stripe', $2, $3, $4::jsonb, $5)",
        event_id, f"evt_{run}_{n}", f"stripe|customer:{customer}", json.dumps({}),
        datetime.now(UTC) if published else None)
    if processed:
        await pool.execute("INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)", CONSUMER, event_id)
        await pool.execute(
            "INSERT INTO entity_state (source, subject, last_event_id, last_type, last_occurred_at, data) "
            "VALUES ('stripe', $1, $2, 'customer.updated', now(), '{}'::jsonb) "
            "ON CONFLICT (source, subject) DO UPDATE SET applied_events = entity_state.applied_events + 1",
            f"customer:{customer}", event_id)


async def test_count_run_counts_only_that_run(pool):
    await _add(pool, "a_b", 1, "cus_a_b_1")
    await _add(pool, "a_b", 2, "cus_a_b_1")
    await _add(pool, "a_b", 3, "cus_a_b_2", published=False, processed=False)
    # Another run whose id matches "a_b" if "_" were a LIKE wildcard: must not be counted.
    await _add(pool, "aXb", 1, "cus_aXb_1")

    c = await count_run(pool, "a_b", CONSUMER, expected=3)
    assert (c.accepted, c.unpublished, c.processed, c.applied) == (3, 1, 2, 2)
    assert not c.settled()
    assert any("lost: 1" in f for f in c.failures())


async def test_run_timing_measures_one_run(pool):
    await _add(pool, "t1", 1, "cus_t1_1")
    await _add(pool, "t1", 2, "cus_t1_2")
    await _add(pool, "other", 1, "cus_other_1")
    t = await run_timing(pool, "t1", CONSUMER)
    assert t["e2e_p50_s"] >= 0 and t["e2e_max_s"] >= t["e2e_p95_s"] >= t["e2e_p50_s"]
    assert await run_timing(pool, "none", CONSUMER) == {}
