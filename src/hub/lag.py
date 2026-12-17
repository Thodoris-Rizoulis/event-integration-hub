"""Where is the backlog? Outbox lag (Postgres) and consumer lag per partition (Kafka).

    python -m hub.lag            one reading
    python -m hub.lag --watch 1  a reading every second (Ctrl+C to stop)
"""

import argparse
import asyncio
import time

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from hub.backpressure import Limits, OutboxMonitor
from hub.config import Settings, get_settings
from hub.db import create_pool


async def consumer_lag(settings: Settings, group: str, topic: str) -> dict[int, int]:
    """partition -> (end offset - committed offset) for a consumer group."""
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    probe = AIOKafkaConsumer(bootstrap_servers=settings.kafka_bootstrap)  # no group: only reads end offsets
    await admin.start()
    await probe.start()
    try:
        committed = await admin.list_consumer_group_offsets(group)
        described = await admin.describe_topics([topic])
        tps = [TopicPartition(topic, p["partition"]) for p in described[0]["partitions"]]
        ends = await probe.end_offsets(tps)
        lag = {}
        for tp in tps:
            meta = committed.get(tp)
            done = meta.offset if meta is not None and meta.offset >= 0 else 0
            lag[tp.partition] = max(0, ends[tp] - done)
        return dict(sorted(lag.items()))
    finally:
        await probe.stop()
        await admin.close()


async def reading(settings: Settings) -> dict:
    pool = await create_pool(settings.database_url, min_size=1, max_size=1)
    try:
        outbox = await OutboxMonitor(pool, Limits(max_backlog=10**9, refresh_s=0)).lag()
    finally:
        await pool.close()
    main = await consumer_lag(settings, settings.consumer_name, settings.topic)
    retry = await consumer_lag(settings, f"{settings.consumer_name}-retry", settings.retry_topic)
    return {"outbox_backlog": outbox.backlog, "outbox_oldest_s": round(outbox.oldest_age_s, 1),
            "consumer_lag": main, "consumer_lag_total": sum(main.values()), "retry_lag_total": sum(retry.values())}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--watch", type=float, help="repeat every N seconds")
    args = parser.parse_args()
    settings = get_settings()
    while True:
        r = asyncio.run(reading(settings))
        print(f"{time.strftime('%H:%M:%S')} outbox={r['outbox_backlog']} (oldest {r['outbox_oldest_s']}s)  "
              f"consumer_lag={r['consumer_lag_total']} {r['consumer_lag']}  retry_lag={r['retry_lag_total']}",
              flush=True)
        if not args.watch:
            return
        time.sleep(args.watch)


if __name__ == "__main__":
    main()
