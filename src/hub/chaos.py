"""Chaos helpers that run inside the hub image (the orchestration lives in chaos/hubctl.py on the host).

    python -m hub.chaos verify --run <run id> [--expect N]
    python -m hub.chaos replay --since-ms <unix ms> [--limit N]

`verify` checks one load run (events `evt_<run>_*` for customers `cus_<run>_*`) against the database and the
ERP mock, and prints one JSON line. Zero loss and zero double processing mean:

- every accepted webhook is in the outbox and was published (nothing left unpublished),
- every one of them was processed by the consumer exactly once (one `processed_events` row each),
- the projection counted each of them exactly once (sum of `entity_state.applied_events` == unique events),
- the ERP applied no idempotency key more than once.

`replay` re-produces records that are already on the main topic (key, value and headers unchanged) to simulate a
broker-level redelivery: a producer retry, a consumer offset reset, or a replay from backup. The consumer must
drop every copy as a duplicate.
"""

import argparse
import asyncio
import json
from dataclasses import asdict, dataclass

import asyncpg
import httpx
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from hub.config import Settings, get_settings
from hub.consumer import producer_forward
from hub.db import create_pool
from hub.kafka import start_producer


@dataclass
class RunCounts:
    run: str
    accepted: int        # outbox rows for the run (one per unique webhook event the hub took)
    unpublished: int     # of those, not yet published to Kafka
    processed: int       # processed_events rows for those events (the consumer's dedup log)
    applied: int         # sum(entity_state.applied_events) over the run's customers
    erp_max_applies: int  # highest apply count of any idempotency key in the ERP mock (0 if unknown)
    expected: int | None = None  # unique events the load generator saw acknowledged, if given

    def failures(self) -> list[str]:
        out = []
        if self.expected is not None and self.accepted != self.expected:
            out.append(f"outbox has {self.accepted} events, the load generator had {self.expected} acknowledged")
        if self.unpublished:
            out.append(f"{self.unpublished} events still unpublished")
        if self.processed < self.accepted:
            out.append(f"lost: {self.accepted - self.processed} events never processed")
        if self.processed > self.accepted:
            out.append(f"processed rows ({self.processed}) exceed events ({self.accepted})")
        if self.applied != self.processed:
            out.append(f"applied {self.applied} times for {self.processed} processed events")
        if self.erp_max_applies > 1:
            out.append(f"ERP applied a key {self.erp_max_applies} times")
        return out

    def settled(self) -> bool:
        """Nothing in flight for this run any more (used to wait for the pipeline to drain)."""
        return self.unpublished == 0 and self.processed >= self.accepted


COUNT_SQL = """
WITH run_events AS (
    SELECT event_id, published_at FROM outbox
    WHERE source = 'stripe' AND idempotency_key LIKE $1
)
SELECT
    (SELECT count(*) FROM run_events)                                    AS accepted,
    (SELECT count(*) FROM run_events WHERE published_at IS NULL)         AS unpublished,
    (SELECT count(*) FROM processed_events p JOIN run_events r USING (event_id)
      WHERE p.consumer = $3)                                             AS processed,
    (SELECT coalesce(sum(applied_events), 0) FROM entity_state
      WHERE source = 'stripe' AND subject LIKE $2)                       AS applied
"""


TIMING_SQL = """
SELECT count(*) AS n,
       extract(epoch FROM max(p.processed_at) - min(p.processed_at))                         AS processing_span_s,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM p.processed_at - o.created_at)) AS e2e_p50_s,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM p.processed_at - o.created_at)) AS e2e_p95_s,
       max(extract(epoch FROM p.processed_at - o.created_at))                                AS e2e_max_s
FROM outbox o JOIN processed_events p ON p.event_id = o.event_id AND p.consumer = $2
WHERE o.source = 'stripe' AND o.idempotency_key LIKE $1
"""


async def run_timing(pool: asyncpg.Pool, run: str, consumer: str) -> dict:
    """Exact numbers for one run from the database: processing rate, and stored -> applied latency
    (outbox row committed by the ingest -> dedup row committed by the consumer)."""
    row = await pool.fetchrow(TIMING_SQL, _like(f"evt_{run}_"), consumer)
    if not row or not row["n"]:
        return {}
    span = float(row["processing_span_s"] or 0)
    return {"processed_per_s": round(row["n"] / span, 1) if span else None,
            **{k: round(float(row[k]), 3) for k in ("e2e_p50_s", "e2e_p95_s", "e2e_max_s")}}


def _like(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


async def count_run(pool: asyncpg.Pool, run: str, consumer: str, erp_max_applies: int = 0,
                    expected: int | None = None) -> RunCounts:
    row = await pool.fetchrow(COUNT_SQL, _like(f"evt_{run}_"), _like(f"customer:cus_{run}_"), consumer)
    return RunCounts(run=run, accepted=row["accepted"], unpublished=row["unpublished"],
                     processed=row["processed"], applied=row["applied"], erp_max_applies=erp_max_applies,
                     expected=expected)


async def erp_max_applies(settings: Settings) -> int:
    if not settings.erp_url:
        return 0
    async with httpx.AsyncClient(base_url=settings.erp_url, timeout=10) as client:
        return (await client.get("/admin/stats")).json().get("max_applies_per_key", 0)


async def _verify(settings: Settings, run: str, expected: int | None) -> int:
    pool = await create_pool(settings.database_url, min_size=1, max_size=2)
    try:
        counts = await count_run(pool, run, settings.consumer_name, await erp_max_applies(settings), expected)
        timing = await run_timing(pool, run, settings.consumer_name) if counts.settled() else {}
    finally:
        await pool.close()
    failures = counts.failures()
    print(json.dumps({**asdict(counts), "settled": counts.settled(), "ok": not failures, "failures": failures,
                      "timing": timing}))
    return 0 if not failures else 1


async def read_since(settings: Settings, topic: str, since_ms: int, limit: int) -> list:
    """Records of `topic` with timestamp >= since_ms, at most `limit`, spread over all partitions."""
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    try:
        [described] = await admin.describe_topics([topic])
    finally:
        await admin.close()
    tps = [TopicPartition(topic, p["partition"]) for p in described.get("partitions", [])]
    consumer = AIOKafkaConsumer(bootstrap_servers=settings.kafka_bootstrap, enable_auto_commit=False,
                                isolation_level="read_committed")
    await consumer.start()
    try:
        consumer.assign(tps)
        starts = await consumer.offsets_for_times({tp: since_ms for tp in tps})
        end = await consumer.end_offsets(tps)
        live = []
        for tp in tps:
            if starts.get(tp) is not None:
                consumer.seek(tp, starts[tp].offset)
                live.append(tp)
        records = []
        while live and len(records) < limit:
            batches = await consumer.getmany(*live, timeout_ms=1000, max_records=500)
            for tp, recs in batches.items():
                records.extend(recs)
            live = [tp for tp in live if await consumer.position(tp) < end[tp]]
        return records[:limit]
    finally:
        await consumer.stop()


async def _replay(settings: Settings, since_ms: int, limit: int) -> int:
    records = await read_since(settings, settings.topic, since_ms, limit)
    producer = await start_producer(settings)
    try:
        forward = producer_forward(producer)
        await asyncio.gather(*(forward(settings.topic, r.key, r.value, list(r.headers or [])) for r in records))
    finally:
        await producer.stop()
    print(json.dumps({"replayed": len(records), "topic": settings.topic, "since_ms": since_ms}))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    v = sub.add_parser("verify", help="check zero loss / zero double processing for one run")
    v.add_argument("--run", required=True)
    v.add_argument("--expect", type=int, help="unique events the load generator saw acknowledged")
    r = sub.add_parser("replay", help="re-produce records already on the main topic (duplicates)")
    r.add_argument("--since-ms", type=int, required=True)
    r.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args()
    settings = get_settings()
    if args.cmd == "verify":
        raise SystemExit(asyncio.run(_verify(settings, args.run, args.expect)))
    raise SystemExit(asyncio.run(_replay(settings, args.since_ms, args.limit)))


if __name__ == "__main__":
    main()
