"""HTTP interface. Senders add events, workflows claim steps, people read and replay."""

import asyncio
import contextlib
import json
import logging
import secrets
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib.resources import files
from typing import Annotated, Any, Literal
from uuid import UUID

import httpx
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest
from pydantic import BaseModel, Field, PositiveFloat

from . import __version__
from .alerts import alert
from .config import Settings, get_settings
from .policy import value_at
from .store import KeyReused, Store, make_pool
from .worker import Worker

EVENTS = Gauge("rkit_events", "Events by route and status", ["route", "status"])
OLDEST = Gauge("rkit_oldest_event_seconds", "Age of the oldest event", ["route", "status"])

Key = Annotated[str, Field(min_length=1, max_length=255)]


class StepRef(BaseModel):
    scope: Key
    key: Key


class StepClaim(StepRef):
    lease_seconds: Annotated[int, Field(ge=5, le=3600)] = 120
    on_expired: Literal["hold", "retry"] = "hold"


class StepDone(StepRef):
    claim_id: UUID
    result: Any = None


class StepRelease(StepRef):
    claim_id: UUID


class StepResolve(StepRef):
    happened: bool


class Failure(BaseModel):
    workflow_id: Key
    workflow_name: Key
    message: Annotated[str, Field(max_length=4000)]
    execution_id: str | None = None
    execution_url: str | None = None
    node: str | None = None


class Replay(BaseModel):
    route: str | None = None
    limit: Annotated[int, Field(ge=1, le=10_000)] = 100
    per_second: PositiveFloat = 5


def store_of(request: Request) -> Store:
    return request.app.state.store  # type: ignore[no-any-return]


def settings_of(request: Request) -> Settings:
    return request.app.state.settings  # type: ignore[no-any-return]


StoreDep = Annotated[Store, Depends(store_of)]
SettingsDep = Annotated[Settings, Depends(settings_of)]
bearer = HTTPBearer(auto_error=False)


def require(name: str) -> Callable[..., None]:
    def check(settings: SettingsDep, given: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]) -> None:
        expected = getattr(settings, name).get_secret_value()
        if given is None or not secrets.compare_digest(given.credentials.encode(), expected.encode()):
            raise HTTPException(401, "missing or wrong token", {"WWW-Authenticate": "Bearer"})

    return check


public = APIRouter()
ingest = APIRouter(dependencies=[Depends(require("ingest_token"))])
workflow = APIRouter(dependencies=[Depends(require("workflow_token"))])
admin = APIRouter(dependencies=[Depends(require("admin_token"))])


@public.get("/healthz")
async def healthz(store: StoreDep) -> dict[str, str]:
    try:
        async with asyncio.timeout(3):
            await store.ping()
    except Exception as exc:
        raise HTTPException(503, "database unavailable") from exc
    return {"status": "ok", "version": __version__}


@public.get("/", response_class=HTMLResponse)
async def console() -> HTMLResponse:
    page = files("reliability_kit").joinpath("console.html").read_text()
    nonce = secrets.token_urlsafe(16)
    csp = (
        f"default-src 'none'; connect-src 'self'; style-src 'nonce-{nonce}'; script-src 'nonce-{nonce}'; "
        "frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
    )
    return HTMLResponse(page.replace("{{nonce}}", nonce), headers={"Content-Security-Policy": csp})


async def read_body(request: Request, limit: int) -> Any:
    raw = bytearray()
    async for chunk in request.stream():
        raw += chunk
        if len(raw) > limit:
            raise HTTPException(413, f"body is larger than {limit} bytes")
    try:
        body = json.loads(raw)
    except ValueError as exc:
        raise HTTPException(400, "body must be JSON") from exc
    if "\\u0000" in raw.decode("utf-8", "ignore"):
        raise HTTPException(400, "body must not contain null characters")
    return body


@ingest.post("/in/{route}", status_code=202)
async def add_event(
    route: str,
    request: Request,
    response: Response,
    store: StoreDep,
    settings: SettingsDep,
    idempotency_key: Annotated[str | None, Header(max_length=255)] = None,
) -> dict[str, Any]:
    if route not in settings.routes:
        raise HTTPException(404, "unknown route")
    body = await read_body(request, settings.max_body_bytes)
    path = settings.routes[route].key_path
    key = idempotency_key or (value_at(body, path) if path else None)
    if not key or len(key) > 255:
        # Hashing the body instead would silently drop two real, identical orders.
        raise HTTPException(422, "send an Idempotency-Key header" + (f" or a value at {path}" if path else ""))
    try:
        event_id, new = await store.add_event(route, key, body)
    except KeyReused as exc:
        raise HTTPException(409, "this key was already used with a different body") from exc
    if not new:
        response.status_code = 200
    return {"id": event_id, "duplicate": not new}


@workflow.post("/steps/claim")
async def claim_step(step: StepClaim, store: StoreDep) -> dict[str, Any]:
    return await store.claim_step(step.scope, step.key, step.lease_seconds, step.on_expired)


@workflow.post("/steps/complete")
async def complete_step(step: StepDone, store: StoreDep) -> dict[str, bool]:
    if not await store.complete_step(step.scope, step.key, step.claim_id, step.result):
        raise HTTPException(409, "this claim is no longer valid")
    return {"ok": True}


@workflow.post("/steps/release")
async def release_step(step: StepRelease, store: StoreDep) -> dict[str, bool]:
    if not await store.release_step(step.scope, step.key, step.claim_id):
        raise HTTPException(409, "this claim is no longer valid")
    return {"ok": True}


@workflow.post("/failures", status_code=201)
async def add_failure(failure: Failure, request: Request, store: StoreDep, settings: SettingsDep) -> dict[str, bool]:
    new = await store.add_failure(failure.model_dump())
    if new:
        where = f" at {failure.node}" if failure.node else ""
        cause = f"workflow failed{where}: {failure.message[:300]}"
        await alert(store, settings, request.app.state.client, failure.workflow_name, cause)
    return {"new": new}


@admin.get("/failures")
async def failures(store: StoreDep, limit: Annotated[int, Query(ge=1, le=500)] = 50) -> list[dict[str, Any]]:
    return await store.list_failures(limit)


@admin.get("/steps/unknown")
async def unknown_steps(store: StoreDep) -> list[dict[str, Any]]:
    return await store.unknown_steps()


@admin.post("/steps/resolve")
async def resolve_step(step: StepResolve, store: StoreDep) -> dict[str, bool]:
    if not await store.resolve_step(step.scope, step.key, step.happened):
        raise HTTPException(409, "only a step with an unknown result can be resolved")
    return {"ok": True}


@admin.get("/events")
async def events(
    store: StoreDep,
    status: Literal["pending", "delivering", "delivered", "dead"] | None = None,
    route: str | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
) -> list[dict[str, Any]]:
    return await store.list_events(status, route, limit)


@admin.get("/events/{event_id}")
async def event(event_id: UUID, store: StoreDep) -> dict[str, Any]:
    found = await store.get_event(event_id)
    if found is None:
        raise HTTPException(404, "no such event")
    return found


@admin.post("/events/{event_id}/replay")
async def replay_one(event_id: UUID, store: StoreDep) -> dict[str, Any]:
    ids = await store.replay(event_id, None, 1, 1)
    if not ids:
        raise HTTPException(409, "only a dead event can be replayed")
    return {"replayed": len(ids)}


@admin.post("/replay")
async def replay_many(request: Replay, store: StoreDep) -> dict[str, Any]:
    ids = await store.replay(None, request.route, request.limit, request.per_second)
    return {"replayed": len(ids)}


@admin.get("/stats")
async def stats(store: StoreDep) -> list[dict[str, Any]]:
    return await store.counts()


@admin.get("/metrics")
async def metrics(store: StoreDep) -> Response:
    EVENTS.clear()
    OLDEST.clear()
    for row in await store.counts():
        EVENTS.labels(row["route"], row["status"]).set(row["n"])
        OLDEST.labels(row["route"], row["status"]).set(row["oldest_seconds"])
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def create_app(settings: Settings | None = None, *, run_worker: bool = True) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        pool = make_pool(settings.database_url.get_secret_value(), settings.worker_concurrency + 10)
        await pool.open(wait=True, timeout=60)
        async with httpx.AsyncClient() as client:
            app.state.store, app.state.settings, app.state.client = Store(pool), settings, client
            await app.state.store.migrate()
            stop = asyncio.Event()
            worker = Worker(app.state.store, settings, client)
            task = asyncio.create_task(worker.run(stop)) if run_worker else None
            try:
                yield
            finally:
                # Finish the deliveries in progress. Anything cut off is picked up again when its lease ends.
                stop.set()
                if task:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(task, 25)
                await pool.close()

    app = FastAPI(title="n8n reliability kit", version=__version__, lifespan=lifespan)
    for router in (public, ingest, workflow, admin):
        app.include_router(router)

    @app.exception_handler(Exception)
    async def unexpected(request: Request, exc: Exception) -> JSONResponse:
        logging.getLogger("rkit").exception("request failed", exc_info=exc)
        return JSONResponse({"detail": "internal error"}, 500)

    return app
