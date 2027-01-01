"""Takes due events and delivers each one to its n8n webhook."""

import asyncio
import contextlib
import json
import logging
import time

import httpx
from prometheus_client import Counter, Histogram

from .alerts import alert
from .config import Settings
from .policy import backoff_seconds, canonical, is_retryable, parse_retry_after
from .store import Row, Store

log = logging.getLogger("rkit.worker")
ATTEMPTS = Counter("rkit_delivery_attempts_total", "Delivery attempts", ["route", "outcome"])
SECONDS = Histogram("rkit_delivery_seconds", "Time one delivery attempt took", ["route"])

# Time left after the HTTP timeout to save the result, before another worker may take the event.
LEASE_MARGIN_SECONDS = 15


def describe(reply: httpx.Response) -> str:
    """The status, plus the reason if the workflow answered {"message": "..."}."""
    with contextlib.suppress(ValueError):
        body = reply.json()
        if isinstance(body, dict) and isinstance(body.get("message"), str):
            return f"HTTP {reply.status_code}: {body['message'][:200]}"
    return f"HTTP {reply.status_code}"


class Worker:
    def __init__(self, store: Store, settings: Settings, client: httpx.AsyncClient) -> None:
        self.store, self.settings, self.client = store, settings, client
        self.leases = {name: r.timeout_seconds + LEASE_MARGIN_SECONDS for name, r in settings.routes.items()}

    async def run(self, stop: asyncio.Event) -> None:
        async with asyncio.TaskGroup() as group:
            for _ in range(self.settings.worker_concurrency):
                group.create_task(self._loop(stop))

    async def _loop(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                worked = await self.run_once()
            except Exception:  # the loop must outlive a database restart
                log.exception("worker error")
                worked = False
            if not worked:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), self.settings.poll_seconds)

    async def run_once(self) -> bool:
        event = await self.store.claim_event(self.leases)
        if event is None:
            return False
        await self._deliver(event)
        return True

    async def _deliver(self, event: Row) -> None:
        route = self.settings.routes[event["route"]]
        # A worker died during the last allowed attempt: stop here instead of trying for ever.
        if event["attempts"] > route.max_attempts:
            await self._finish(event, "dead", None, "worker stopped during the last attempt", 0, 0)
            return
        payload = canonical(event["body"])
        started = time.monotonic()
        status: int | None = None
        error: str | None = None
        retry_after: float | None = None
        try:
            # The client timeout covers each read; this one covers the whole request, so the lease holds.
            async with asyncio.timeout(route.timeout_seconds):
                reply = await self.client.post(
                    route.url,
                    content=payload,
                    timeout=route.timeout_seconds,
                    headers={name: value.get_secret_value() for name, value in route.headers.items()}
                    | {
                        "Content-Type": "application/json",
                        "Idempotency-Key": event["idempotency_key"],
                        "X-Rkit-Event": str(event["id"]),
                        "X-Rkit-Attempt": str(event["attempts"]),
                    },
                )
            status = reply.status_code
            if not reply.is_success:
                error = describe(reply)
                retry_after = parse_retry_after(reply.headers.get("Retry-After"))
        except (TimeoutError, httpx.TimeoutException):
            error = "timeout"
        except httpx.HTTPError as exc:
            error = type(exc).__name__
        duration = time.monotonic() - started
        SECONDS.labels(event["route"]).observe(duration)

        delay = 0.0
        if error is None:
            outcome = "delivered"
        elif is_retryable(status) and event["attempts"] < route.max_attempts:
            outcome = "retry"
            s = self.settings
            delay = backoff_seconds(event["attempts"], s.backoff_base_seconds, s.backoff_cap_seconds)
            if retry_after is not None:
                delay = max(delay, min(retry_after, 3600))
        else:
            outcome = "dead"
        await self._finish(event, outcome, status, error, int(duration * 1000), delay)

    async def _finish(
        self, event: Row, outcome: str, status: int | None, error: str | None, ms: int, delay: float
    ) -> None:
        applied = await self.store.finish_attempt(
            event,
            outcome,  # type: ignore[arg-type]
            http_status=status,
            error=error,
            duration_ms=ms,
            delay_seconds=delay,
        )
        ATTEMPTS.labels(event["route"], outcome).inc()
        log.info(
            json.dumps(
                {
                    "event": "attempt",
                    "id": str(event["id"]),
                    "route": event["route"],
                    "attempt": event["attempts"],
                    "outcome": outcome,
                    "status": status,
                    "error": error,
                    "ms": ms,
                    "retry_in": round(delay, 2),
                }
            )
        )
        if outcome == "dead" and applied:
            await alert(
                self.store,
                self.settings,
                self.client,
                f"Route {event['route']}",
                f"event went to dead letters: {error}",
            )
