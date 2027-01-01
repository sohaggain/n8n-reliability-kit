import asyncio
import json

import httpx
import pytest

from reliability_kit.store import KeyReused

pytestmark = pytest.mark.anyio


async def drain(worker, seconds=5):
    async with asyncio.timeout(seconds):
        while any(r["status"] in {"pending", "delivering"} for r in await worker.store.counts()):
            await worker.run_once() or await asyncio.sleep(0.002)


async def test_same_event_sent_at_once_is_stored_once(store):
    results = await asyncio.gather(*(store.add_event("orders", "k1", {"n": 1}) for _ in range(20)))
    assert len({event_id for event_id, _ in results}) == 1
    assert sum(new for _, new in results) == 1


async def test_reused_key_with_other_body_is_refused(store):
    await store.add_event("orders", "k1", {"n": 1})
    with pytest.raises(KeyReused):
        await store.add_event("orders", "k1", {"n": 2})


async def test_retries_until_it_works_and_keeps_the_key(store, worker):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(503 if len(seen) < 3 else 200)

    event_id, _ = await store.add_event("orders", "k1", {"name": "রহিম"})
    await drain(worker(handler))
    event = await store.get_event(event_id)
    assert (event["status"], event["attempts"]) == ("delivered", 3)
    assert [h["outcome"] for h in event["history"]] == ["retry", "retry", "delivered"]
    assert {r.headers["Idempotency-Key"] for r in seen} == {"k1"}
    assert [r.headers["X-Rkit-Attempt"] for r in seen] == ["1", "2", "3"]
    last = seen[-1]
    assert json.loads(last.content) == {"name": "রহিম"}
    assert last.headers["X-Kit-Auth"] == "secret-for-n8n"


async def test_wrong_request_goes_to_dead_letters_at_once(store, worker):
    event_id, _ = await store.add_event("orders", "k1", {})
    await drain(worker(lambda _: httpx.Response(422, json={"message": "check the invoice"})))
    event = await store.get_event(event_id)
    assert (event["status"], event["attempts"], event["last_error"]) == ("dead", 1, "HTTP 422: check the invoice")


async def test_dead_after_the_last_attempt_then_replayed(store, worker):
    def down(request):
        raise httpx.ConnectError("refused", request=request)

    event_id, _ = await store.add_event("orders", "k1", {})
    await drain(worker(down))
    event = await store.get_event(event_id)
    assert (event["status"], event["attempts"], event["last_error"]) == ("dead", 3, "ConnectError")

    assert await store.replay(event_id, None, 1, 1) == [event_id]
    assert await store.replay(event_id, None, 1, 1) == []  # only dead events
    await drain(worker(lambda _: httpx.Response(200)))
    event = await store.get_event(event_id)
    assert (event["status"], event["replays"], len(event["history"])) == ("delivered", 1, 4)


async def test_replay_is_spread_out(store, sql):
    for n in range(5):
        await store.add_event("orders", f"k{n}", {})
    sql("UPDATE events SET status = 'dead'")
    await store.replay(None, "orders", 100, 2)
    spread = sql("SELECT extract(epoch FROM max(next_attempt_at) - min(next_attempt_at)) FROM events")
    assert float(spread[0][0]) == pytest.approx(2)


async def test_retry_after_is_respected(store, worker, sql):
    await store.add_event("orders", "k1", {})
    await worker(lambda _: httpx.Response(429, headers={"Retry-After": "60"})).run_once()
    assert float(sql("SELECT extract(epoch FROM next_attempt_at - now()) FROM events")[0][0]) > 55


async def test_many_workers_deliver_each_event_once(store, worker):
    seen = []

    def handler(request):
        seen.append(request.headers["Idempotency-Key"])
        return httpx.Response(200)

    for n in range(60):
        await store.add_event("orders", f"k{n}", {"n": n})
    w = worker(handler)
    await asyncio.gather(*(drain(w) for _ in range(10)))
    assert sorted(seen) == sorted(f"k{n}" for n in range(60))


async def test_event_of_a_dead_worker_is_taken_over(store, worker, sql):
    await store.add_event("orders", "k1", {})
    lost = await store.claim_event({"orders": 30})
    assert await store.claim_event({"orders": 30}) is None  # still leased
    sql("UPDATE events SET lease_until = now() - interval '1 second'")
    await drain(worker(lambda _: httpx.Response(200)))
    # The first worker wakes up late. Its result must not overwrite the delivered event.
    applied = await store.finish_attempt(lost, "dead", http_status=None, error="late", duration_ms=1)
    assert not applied
    assert (await store.get_event(lost["id"]))["status"] == "delivered"


async def test_event_that_kills_its_worker_every_time_stops(store, worker, sql):
    await store.add_event("orders", "k1", {})
    for _ in range(3):
        await store.claim_event({"orders": 30})
        sql("UPDATE events SET lease_until = now() - interval '1 second'")
    await drain(worker(lambda _: pytest.fail("must not be sent again")))
    assert sql("SELECT status FROM events") == [("dead",)]


async def test_one_alert_for_an_outage(store, settings, worker, sql):
    settings.alert_webhook_url = type(settings.admin_token)("http://chat.test/hook")
    alerts = []

    def handler(request):
        if request.url.host == "chat.test":
            alerts.append(json.loads(request.content)["text"])
            return httpx.Response(200)
        return httpx.Response(400)

    for n in range(5):
        await store.add_event("orders", f"k{n}", {})
    w = worker(handler)
    await drain(w)
    assert alerts == ["Route orders: event went to dead letters: HTTP 400"]
    sql("UPDATE alerts SET last_sent = now() - interval '1 day'")
    await store.add_event("orders", "k9", {})
    await drain(w)
    assert alerts[1].endswith("(4 more since the last alert)")
