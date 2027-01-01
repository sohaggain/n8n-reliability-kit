import random
from datetime import UTC, datetime

import pytest

from reliability_kit.policy import backoff_seconds, body_hash, is_retryable, parse_retry_after, value_at


@pytest.mark.parametrize("status", [None, 404, 408, 425, 429, 500, 502, 503, 504])
def test_passing_problems_are_retried(status):
    assert is_retryable(status)


@pytest.mark.parametrize("status", [301, 400, 401, 403, 410, 422])
def test_wrong_requests_are_not_retried(status):
    assert not is_retryable(status)


def test_backoff_grows_to_the_cap_and_is_spread_out():
    rng = random.Random(1)
    for attempt, ceiling in [(1, 2), (2, 4), (5, 32), (50, 60)]:
        waits = [backoff_seconds(attempt, 2, 60, rng) for _ in range(500)]
        assert 0 <= min(waits) and max(waits) <= ceiling
        assert max(waits) > ceiling * 0.9 and min(waits) < ceiling * 0.1


def test_retry_after_accepts_seconds_and_dates():
    now = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
    assert parse_retry_after("7") == 7
    assert parse_retry_after("Fri, 01 Jan 2027 12:00:30 GMT", now) == 30
    assert parse_retry_after("Fri, 01 Jan 2027 11:00:00 GMT", now) == 0
    assert parse_retry_after("soon") is None
    assert parse_retry_after(None) is None


def test_hash_ignores_key_order_but_not_values():
    assert body_hash({"a": 1, "b": 2}) == body_hash({"b": 2, "a": 1})
    assert body_hash({"a": 1}) != body_hash({"a": "1"})


def test_key_is_read_from_the_body():
    body = {"order": {"id": 42, "vip": True, "empty": ""}}
    assert value_at(body, "order.id") == "42"
    for path in ("order.vip", "order.empty", "order.none", "order", "order.id.deeper"):
        assert value_at(body, path) is None
