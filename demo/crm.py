"""A pretend CRM that fails on purpose. Same order, same call number, same failure, so runs can be compared.

FAIL_REFUSE: share of calls answered with 503 before doing any work.
FAIL_SILENT: share of calls that create the invoice and then never answer in time.
"""

import asyncio
import hashlib
import os
from collections import Counter

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

REFUSE = float(os.environ.get("FAIL_REFUSE", "0.2"))
SILENT = float(os.environ.get("FAIL_SILENT", "0.03"))

app = FastAPI(title="Demo CRM")
calls: Counter[str] = Counter()
invoices: Counter[str] = Counter()


class Invoice(BaseModel):
    order: str


def luck(order: str, call: int) -> float:
    # "kit-17" and "plain-17" get the same luck: only the number counts.
    digest = hashlib.sha256(f"{order.rsplit('-', 1)[-1]}:{call}".encode()).digest()
    return int.from_bytes(digest[:8]) / 2**64


@app.post("/invoices")
async def create(invoice: Invoice) -> dict[str, str]:
    calls[invoice.order] += 1
    draw = luck(invoice.order, calls[invoice.order])
    if draw < REFUSE:
        raise HTTPException(503, "busy, try again")
    invoices[invoice.order] += 1
    if draw < REFUSE + SILENT:
        await asyncio.sleep(8)  # longer than the workflow waits
    return {"invoice": f"INV-{invoice.order}"}


@app.get("/invoices")
async def read() -> dict[str, int]:
    return dict(invoices)


@app.delete("/invoices")
async def reset() -> None:
    calls.clear()
    invoices.clear()


@app.post("/alerts")
async def alert(message: dict[str, str]) -> None:
    """Stands in for a chat channel: alerts appear in this service's log."""
    print("ALERT", message.get("text"), flush=True)
