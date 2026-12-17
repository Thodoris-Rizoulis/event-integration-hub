"""Sign and post a webhook, for local testing.

    python -m hub.send stripe '{"id": "evt_1", ...}' [--times 3] [--url http://localhost:8000]
    python -m hub.send generic '{"type": "...", "subject": "..."}' --idempotency-key k1

The secret comes from HUB_<SOURCE>_WEBHOOK_SECRET (same variable the ingest uses).
"""

import argparse
import asyncio
import json
import sys

import httpx

from hub.config import get_settings
from hub.signing import SIGNATURE_HEADERS, sign


async def send(url: str, source: str, body: bytes, secret: str, times: int = 1,
               idempotency_key: str | None = None) -> list[httpx.Response]:
    headers = {"content-type": "application/json"}
    if idempotency_key:
        headers["idempotency-key"] = idempotency_key
    async with httpx.AsyncClient(base_url=url, timeout=10) as client:
        async def one() -> httpx.Response:
            signed = dict(headers)
            if secret:
                signed[SIGNATURE_HEADERS[source]] = sign(secret, body)
            return await client.post(f"/webhooks/{source}", content=body, headers=signed)

        return await asyncio.gather(*(one() for _ in range(times)))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source", choices=sorted(SIGNATURE_HEADERS))
    parser.add_argument("payload", help="JSON body, or @file.json, or - for stdin")
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--times", type=int, default=1, help="send the same webhook N times concurrently")
    parser.add_argument("--idempotency-key")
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
    for resp in asyncio.run(send(args.url, args.source, body, secret, args.times, args.idempotency_key)):
        print(resp.status_code, resp.text)


if __name__ == "__main__":
    main()
