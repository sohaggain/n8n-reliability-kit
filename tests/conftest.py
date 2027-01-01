import os
from collections.abc import AsyncIterator, Callable

import httpx
import psycopg
import pytest

from reliability_kit.config import Route, Settings
from reliability_kit.store import Store, make_pool
from reliability_kit.worker import Worker

DATABASE_URL = os.environ.get("TEST_DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5432/rkit_test")
Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def settings() -> Settings:
    return Settings(
        _env_file=None,
        database_url=DATABASE_URL,
        admin_token="admin-token-for-tests",
        ingest_token="ingest-token-for-tests",
        workflow_token="workflow-token-for-tests",
        routes={
            "orders": Route(
                url="http://n8n.test/webhook/orders",
                max_attempts=3,
                key_path="order.id",
                headers={"X-Kit-Auth": "secret-for-n8n"},
            )
        },
        backoff_base_seconds=0.001,
        backoff_cap_seconds=0.002,
    )


@pytest.fixture
async def store(anyio_backend: str) -> AsyncIterator[Store]:
    pool = make_pool(DATABASE_URL, 20)
    await pool.open(wait=True)
    store = Store(pool)
    await store.migrate()
    async with pool.connection() as conn:
        await conn.execute("TRUNCATE events, attempts, steps, failures, alerts")
    yield store
    await pool.close()


@pytest.fixture
def worker(store: Store, settings: Settings) -> Callable[[Handler], Worker]:
    def build(handler: Handler) -> Worker:
        return Worker(store, settings, httpx.AsyncClient(transport=httpx.MockTransport(handler)))

    return build


@pytest.fixture
def sql() -> Callable[[str], list[tuple]]:
    def run(query: str) -> list[tuple]:
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            cursor = conn.execute(query)
            return cursor.fetchall() if cursor.description else []

    return run
