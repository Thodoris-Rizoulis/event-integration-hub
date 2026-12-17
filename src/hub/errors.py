"""Failure classes. The consumer routes on these (see docs/design.md, "Failure handling")."""


class TransientError(Exception):
    """May succeed if tried again later (timeouts, 5xx, 429). Retried, then dead-lettered."""


class PermanentError(Exception):
    """Will fail the same way every time (validation, 4xx). Dead-lettered without retries."""
