"""Stripe-style webhook signatures: header `t=<ts>,v1=<hex hmac-sha256(secret, "<ts>.<raw body>")>`."""

import hashlib
import hmac
import time

DEFAULT_TOLERANCE_S = 300

# Header that carries the signature, per source.
SIGNATURE_HEADERS = {"stripe": "stripe-signature", "generic": "x-hub-signature"}


class InvalidSignature(ValueError):
    pass


def _mac(secret: str, timestamp: int, body: bytes) -> str:
    return hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()


def sign(secret: str, body: bytes, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    return f"t={ts},v1={_mac(secret, ts, body)}"


def verify(secret: str, body: bytes, header: str | None, tolerance_s: int = DEFAULT_TOLERANCE_S,
           now: float | None = None) -> None:
    """Raise InvalidSignature unless `header` is a valid, fresh signature of `body`."""
    if not header:
        raise InvalidSignature("missing signature header")
    timestamp: int | None = None
    candidates: list[str] = []
    for part in header.split(","):
        key, _, value = part.strip().partition("=")
        if key == "t":
            try:
                timestamp = int(value)
            except ValueError:
                raise InvalidSignature("bad timestamp") from None
        elif key == "v1":
            candidates.append(value)
    if timestamp is None or not candidates:
        raise InvalidSignature("malformed signature header")
    current = time.time() if now is None else now
    if abs(current - timestamp) > tolerance_s:
        raise InvalidSignature("timestamp outside tolerance")
    expected = _mac(secret, timestamp, body)
    # Several v1 values are allowed (secret rotation); compare in constant time.
    if not any(hmac.compare_digest(expected, c) for c in candidates):
        raise InvalidSignature("signature mismatch")
