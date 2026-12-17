"""Dead-letter queue tool.

    python -m hub.dlq list
    python -m hub.dlq replay --event-id <uuid> [--event-id ...]
    python -m hub.dlq replay --error-type TransientError
    python -m hub.dlq replay --all [--dry-run]

Replay re-produces the original key and value to the main topic, with a fresh retry budget. It keeps no state:
replaying the same dead letter twice is harmless, because processing is idempotent end to end.
"""

import argparse
import asyncio
import json
from dataclasses import dataclass

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from hub.config import Settings, get_settings
from hub.consumer import H_ATTEMPT, H_ERROR, H_ERROR_TYPE, Forward, producer_forward
from hub.kafka import start_producer
from hub.telemetry import headers_from_kafka, kafka_headers

H_REPLAYED_FROM = "x-replayed-from"


@dataclass(frozen=True)
class DeadLetter:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    headers: dict[str, str]

    @classmethod
    def from_record(cls, record: ConsumerRecord) -> "DeadLetter":
        return cls(record.topic, record.partition, record.offset, record.key, record.value,
                   headers_from_kafka(record.headers))

    @property
    def event_id(self) -> str | None:
        try:
            return str(json.loads(self.value)["event_id"])
        except (TypeError, ValueError, KeyError):
            return None

    @property
    def error_type(self) -> str:
        return self.headers.get(H_ERROR_TYPE, "")


def select(letters: list[DeadLetter], event_ids: list[str] | None = None, error_type: str | None = None,
           everything: bool = False) -> list[DeadLetter]:
    if everything:
        return list(letters)
    wanted = set(event_ids or [])
    return [
        dl for dl in letters
        if (wanted and dl.event_id in wanted) or (error_type and dl.error_type == error_type)
    ]


async def replay(letters: list[DeadLetter], forward: Forward, topic: str) -> int:
    for dl in letters:
        # Drop the retry bookkeeping (fresh budget), keep trace context, say where it came from.
        headers = {k: v for k, v in dl.headers.items() if not k.startswith("x-")}
        headers[H_REPLAYED_FROM] = f"{dl.topic}:{dl.partition}:{dl.offset}"
        await forward(topic, dl.key, dl.value, kafka_headers(headers))
    return len(letters)


async def read_all(settings: Settings) -> list[DeadLetter]:
    """Read the whole DLQ topic without a consumer group (nothing is committed)."""
    # A consumer only knows partitions of topics it subscribed to, so ask the admin API.
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    try:
        [described] = await admin.describe_topics([settings.dlq_topic])
    finally:
        await admin.close()
    tps = [TopicPartition(settings.dlq_topic, p["partition"]) for p in described.get("partitions", [])]
    if not tps:
        return []
    consumer = AIOKafkaConsumer(bootstrap_servers=settings.kafka_bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        consumer.assign(tps)
        await consumer.seek_to_beginning(*tps)
        end = await consumer.end_offsets(tps)
        letters: list[DeadLetter] = []
        async def behind() -> bool:
            return any([await consumer.position(tp) < end[tp] for tp in tps])

        while await behind():
            batches = await consumer.getmany(timeout_ms=1000)
            for records in batches.values():
                letters.extend(DeadLetter.from_record(r) for r in records)
        return sorted(letters, key=lambda d: (d.partition, d.offset))
    finally:
        await consumer.stop()


async def _list(settings: Settings) -> None:
    letters = await read_all(settings)
    print(f"{len(letters)} dead letter(s) in {settings.dlq_topic}")
    for dl in letters:
        print(f"  {dl.partition}:{dl.offset}  event={dl.event_id}  attempts={dl.headers.get(H_ATTEMPT, '0')}  "
              f"{dl.error_type}: {dl.headers.get(H_ERROR, '')[:120]}")


async def _replay(settings: Settings, event_ids: list[str], error_type: str | None, everything: bool,
                  dry_run: bool) -> None:
    chosen = select(await read_all(settings), event_ids, error_type, everything)
    print(f"{len(chosen)} dead letter(s) selected")
    for dl in chosen:
        print(f"  {dl.partition}:{dl.offset}  event={dl.event_id}  {dl.error_type}")
    if dry_run or not chosen:
        return
    producer = await start_producer(settings)
    try:
        n = await replay(chosen, producer_forward(producer), settings.topic)
    finally:
        await producer.stop()
    print(f"replayed {n} to {settings.topic}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    rp = sub.add_parser("replay")
    rp.add_argument("--event-id", action="append", default=[])
    rp.add_argument("--error-type")
    rp.add_argument("--all", action="store_true")
    rp.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    settings = get_settings()
    if args.cmd == "list":
        asyncio.run(_list(settings))
    else:
        if not (args.event_id or args.error_type or args.all):
            parser.error("replay needs --event-id, --error-type or --all")
        asyncio.run(_replay(settings, args.event_id, args.error_type, args.all, args.dry_run))


if __name__ == "__main__":
    main()
