"""Sends the same orders through three set-ups while n8n is killed half-way, then counts invoices.

plain        Webhook -> Create invoice. The sender calls once.
plain-retry  The same, with n8n's own "Retry On Fail" (3 tries). The sender also tries 3 times.
kit          Sender -> kit -> n8n, with the invoice as a guarded step. The sender also tries 3 times.
"""

import argparse
import asyncio
import json
import os
import random
import subprocess
import time
from pathlib import Path

import httpx


async def send(client: httpx.AsyncClient, url: str, body: dict, tries: int, headers: dict[str, str]) -> bool:
    for attempt in range(tries):
        try:
            if (await client.post(url, json=body, headers=headers, timeout=15)).is_success:
                return True
        except httpx.HTTPError:
            pass
        if attempt < tries - 1:
            await asyncio.sleep(1)
    return False


async def healthy(client: httpx.AsyncClient, url: str, seconds: float = 180) -> None:
    async with asyncio.timeout(seconds):
        while True:
            try:
                # Webhooks register shortly after /healthz answers; a GET on a POST webhook then returns 404 either way.
                if (await client.get(url)).is_success:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.5)


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--orders", type=int, default=300)
    p.add_argument("--n8n", default="http://127.0.0.1:5678")
    p.add_argument("--kit", default="http://127.0.0.1:8000")
    p.add_argument("--crm", default="http://127.0.0.1:9000")
    p.add_argument("--kill-n8n", required=True, help="shell command that kills n8n without warning")
    p.add_argument("--start-n8n", required=True, help="shell command that starts it again and returns")
    p.add_argument("--n8n-version", default="unknown")
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    ingest = {"Authorization": f"Bearer {os.environ['RKIT_INGEST_TOKEN']}"}
    admin = {"Authorization": f"Bearer {os.environ['RKIT_ADMIN_TOKEN']}"}
    setups = {
        "plain": (f"{args.n8n}/webhook/plain", 1, {}),
        "plain-retry": (f"{args.n8n}/webhook/plain-retry", 3, {}),
        "kit": (f"{args.kit}/in/orders", 3, ingest),
    }
    results = {}
    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=50)) as client:
        for name, (url, tries, headers) in setups.items():
            await healthy(client, f"{args.n8n}/healthz")
            await asyncio.sleep(5)
            # The same sequence for every set-up. One order in five is sent twice, as webhook senders do.
            rng = random.Random(7)
            numbers = [n for n in range(args.orders) for _ in range(2 if rng.random() < 0.2 else 1)]
            orders = [f"{name}-{n}" for n in numbers]
            gate = asyncio.Semaphore(10)

            async def one(order: str, url=url, tries=tries, headers=headers, gate=gate) -> bool:
                async with gate:
                    return await send(client, url, {"order": {"id": order}}, tries, headers)

            started = time.monotonic()
            half = len(orders) // 2
            first = [asyncio.create_task(one(o)) for o in orders[:half]]
            # Kill while requests are in progress, not between them.
            while sum(t.done() for t in first) < half * 0.8:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
            await asyncio.to_thread(subprocess.run, args.kill_n8n, shell=True, check=True)
            second = [asyncio.create_task(one(o)) for o in orders[half:]]
            await asyncio.sleep(5)
            await asyncio.to_thread(subprocess.run, args.start_n8n, shell=True, check=True)
            accepted = await asyncio.gather(*first, *second)
            dead = unknown = 0
            if name == "kit":
                while True:
                    stats = (await client.get(f"{args.kit}/stats", headers=admin)).json()
                    if not any(s["status"] in {"pending", "delivering"} for s in stats):
                        break
                    await asyncio.sleep(1)
                dead = sum(s["n"] for s in stats if s["status"] == "dead")
                unknown = len((await client.get(f"{args.kit}/steps/unknown", headers=admin)).json())
            else:
                await asyncio.sleep(10)
            invoices = (await client.get(f"{args.crm}/invoices")).json()
            counts = [invoices.get(f"{name}-{n}", 0) for n in range(args.orders)]
            results[name] = {
                "orders": args.orders,
                "messages_sent": len(orders),
                "messages_accepted": sum(accepted),
                "orders_without_invoice": counts.count(0),
                "orders_with_extra_invoices": sum(c > 1 for c in counts),
                "extra_invoices": sum(c - 1 for c in counts if c > 1),
                "waiting_for_a_person": dead,
                "steps_marked_unknown": unknown,
                "seconds": round(time.monotonic() - started, 1),
            }
            print(name, json.dumps(results[name]), flush=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    report = {
        "date": time.strftime("%Y-%m-%d"),
        "n8n": args.n8n_version,
        "faults": "CRM: 20% refused, 3% silent. n8n killed once per set-up, started again after 5 s.",
        "results": results,
    }
    args.out.write_text(json.dumps(report, indent=2) + "\n")


asyncio.run(main())
