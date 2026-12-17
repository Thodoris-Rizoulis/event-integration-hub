"""Sign and post a webhook, for local testing.

    python -m hub.send stripe '{"id": "evt_1", ...}' [--times 3] [--url http://localhost:8000]
    python -m hub.send generic '{"type": "...", "subject": "..."}' --idempotency-key k1

The secret comes from HUB_<SOURCE>_WEBHOOK_SECRET (same variable the ingest uses).
Like Stripe, it retries a 503 (ingest backpressure) after the Retry-After delay, re-signing each attempt.
"""

import argparse
import asyncio
import json
import sys

import httpx

from hub.config import get_settings
from hub.signing import SIGNATURE_HEADERS, sign


async def send(url: str, source: str, body: bytes, secret: str, times: int = 1,
               idempotency_key: str | None = None, retries_on_503: int = 0,
               max_retry_after_s: float = 30.0) -> list[httpx.Response]:
    headers = {"content-type": "application/json"}
    if idempotency_key:
        headers["idempotency-key"] = idempotency_key
    async with httpx.AsyncClient(base_url=url, timeout=10) as client:
        async def one() -> httpx.Response:
            for attempt in range(retries_on_503 + 1):
                signed = dict(headers)
                if secret:
                    signed[SIGNATURE_HEADERS[source]] = sign(secret, body)
                resp = await client.post(f"/webhooks/{source}", content=body, headers=signed)
                if resp.status_code != 503 or attempt == retries_on_503:
                    return resp
                await asyncio.sleep(min(max_retry_after_s, float(resp.headers.get("retry-after", "1"))))
            raise AssertionError("unreachable")

        return await asyncio.gather(*(one() for _ in range(times)))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source", choices=sorted(SIGNATURE_HEADERS))
    parser.add_argument("payload", help="JSON body, or @file.json, or - for stdin")
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--times", type=int, default=1, help="send the same webhook N times concurrently")
    parser.add_argument("--idempotency-key")
    parser.add_argument("--retries", type=int, default=5, help="retries after 503 Retry-After (default 5)")
    args = parser.parse_args()

    if args.payload == "-":
        text = sys.stdin.read()
    elif args.payload.startswith("@"):
        with open(args.payload[1:], encoding="utf-8") as f:
            text = f.read()
    else:
        text = args.payload
    body = json.dumps(json.loads(text)).encode()  # validate + normalize
    secret = get_settings().webhook_secrets[args.source]
    for resp in asyncio.run(send(args.url, args.source, body, secret, args.times, args.idempotency_key,
                                 args.retries)):
        print(resp.status_code, resp.text)


if __name__ == "__main__":
    main()
