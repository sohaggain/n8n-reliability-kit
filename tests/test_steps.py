import asyncio

import pytest

pytestmark = pytest.mark.anyio


async def test_one_caller_runs_the_step(store):
    answers = await asyncio.gather(*(store.claim_step("invoice", "42", 60, "hold") for _ in range(20)))
    decisions = [a["decision"] for a in answers]
    assert decisions.count("run") == 1 and decisions.count("busy") == 19
    claim = next(a["claim_id"] for a in answers if a["decision"] == "run")
    assert await store.complete_step("invoice", "42", claim, {"invoice": "INV-1"})
    later = await store.claim_step("invoice", "42", 60, "hold")
    assert (later["decision"], later["result"]) == ("skip", {"invoice": "INV-1"})


async def test_released_step_can_run_again(store):
    claim = (await store.claim_step("invoice", "42", 60, "hold"))["claim_id"]
    assert await store.release_step("invoice", "42", claim)
    assert (await store.claim_step("invoice", "42", 60, "hold"))["decision"] == "run"


async def test_abandoned_step_waits_for_a_person(store, sql):
    await store.claim_step("invoice", "42", 60, "hold")
    sql("UPDATE steps SET lease_until = now() - interval '1 second'")
    assert (await store.claim_step("invoice", "42", 60, "hold"))["decision"] == "unknown"
    assert [s["key"] for s in await store.unknown_steps()] == ["42"]
    assert await store.resolve_step("invoice", "42", happened=True)
    assert (await store.claim_step("invoice", "42", 60, "hold"))["decision"] == "skip"


async def test_person_says_it_did_not_happen(store, sql):
    await store.claim_step("invoice", "42", 60, "hold")
    assert not await store.resolve_step("invoice", "42", happened=False)  # still running
    sql("UPDATE steps SET lease_until = now() - interval '1 second'")
    assert await store.resolve_step("invoice", "42", happened=False)
    assert (await store.claim_step("invoice", "42", 60, "hold"))["decision"] == "run"


async def test_repeatable_step_is_taken_over_once_and_old_claim_is_void(store, sql):
    old = (await store.claim_step("tag", "42", 60, "retry"))["claim_id"]
    sql("UPDATE steps SET lease_until = now() - interval '1 second'")
    answers = await asyncio.gather(*(store.claim_step("tag", "42", 60, "retry") for _ in range(10)))
    assert [a["decision"] for a in answers].count("run") == 1
    assert not await store.complete_step("tag", "42", old, None)


async def test_purge_keeps_dead_events(store, sql):
    for n, status in enumerate(["delivered", "dead", "pending"]):
        await store.add_event("orders", f"k{n}", {})
        sql(
            f"UPDATE events SET status = '{status}', finished_at = now() - interval '40 days' "
            f"WHERE idempotency_key = 'k{n}'"
        )
    assert await store.purge(30) == 1
    assert {r["status"] for r in await store.counts()} == {"dead", "pending"}
