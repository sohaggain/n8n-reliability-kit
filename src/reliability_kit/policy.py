"""Decisions with no I/O: which failures to retry, and how long to wait."""

import hashlib
import json
import random
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

# The request may succeed later. Every other 4xx means the request itself is wrong, so retrying cannot help.
# 404 is here because n8n answers 404 while it starts, before its webhooks are registered.
RETRYABLE_4XX = {404, 408, 409, 423, 425, 429}


def is_retryable(http_status: int | None) -> bool:
    """None means no response arrived: a timeout or a connection error."""
    if http_status is None:
        return True
    return http_status >= 500 or http_status in RETRYABLE_4XX


def backoff_seconds(attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Exponential backoff with full jitter, so events that failed together do not return together."""
    ceiling = min(cap, base * 2 ** min(attempt - 1, 30))
    return (rng or random).uniform(0, ceiling)


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Retry-After holds either seconds or an HTTP date."""
    if not value:
        return None
    if value.strip().isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - (now or datetime.now(UTC))).total_seconds())


def canonical(body: Any) -> bytes:
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def body_hash(body: Any) -> str:
    return hashlib.sha256(canonical(body)).hexdigest()


def value_at(body: Any, path: str) -> str | None:
    """Reads "data.object.id" from nested objects. Only text and whole numbers can be keys."""
    for part in path.split("."):
        if not isinstance(body, dict) or part not in body:
            return None
        body = body[part]
    if isinstance(body, bool) or not isinstance(body, str | int) or body == "":
        return None
    return str(body)
