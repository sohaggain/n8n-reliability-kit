"""Every database query. PostgreSQL is the queue: one place to back up, and no broker to run."""

from importlib.resources import files
from typing import Any, Literal
from uuid import UUID, uuid4

from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from .policy import body_hash

Row = dict[str, Any]
Pool = AsyncConnectionPool[Any]


class KeyReused(Exception):
    """The same idempotency key arrived with a different body."""


def make_pool(url: str, size: int = 10) -> Pool:
    return AsyncConnectionPool(
        url, min_size=1, max_size=size, open=False, kwargs={"row_factory": dict_row, "client_encoding": "utf8"}
    )


class Store:
    def __init__(self, pool: Pool) -> None:
        self.pool = pool

    async def _rows(self, sql: str, params: Any = None) -> list[DictRow]:
        async with self.pool.connection() as conn:
            cursor = await conn.execute(sql, params)
            return await cursor.fetchall() if cursor.description else []

    async def migrate(self) -> None:
        async with self.pool.connection() as conn:
            # Two replicas starting together must not race on CREATE TABLE.
            await conn.execute("SELECT pg_advisory_xact_lock(7241001)")
            await conn.execute(files("reliability_kit").joinpath("schema.sql").read_text())

    async def ping(self) -> None:
        await self._rows("SELECT 1")

    # Events

    async def add_event(self, route: str, key: str, body: Any) -> tuple[UUID, bool]:
        """Returns the event id and whether it is new. Commits before the sender gets its answer."""
        digest = body_hash(body)
        rows = await self._rows(
            """INSERT INTO events (route, idempotency_key, body, body_hash) VALUES (%s, %s, %s, %s)
               ON CONFLICT (route, idempotency_key) DO NOTHING RETURNING id""",
            (route, key, Jsonb(body), digest),
        )
        if rows:
            return rows[0]["id"], True
        found = await self._rows(
            "SELECT id, body_hash FROM events WHERE route = %s AND idempotency_key = %s", (route, key)
        )
        if found[0]["body_hash"] != digest:
            raise KeyReused
        return found[0]["id"], False

    async def claim_event(self, lease_seconds: dict[str, float]) -> Row | None:
        """Takes one due event, or one whose worker died. SKIP LOCKED lets many workers run side by side."""
        rows = await self._rows(
            """WITH lease AS (SELECT * FROM unnest(%s::text[], %s::float[]) AS l(route, seconds)),
               due AS (
                 SELECT e.id, l.seconds FROM events e JOIN lease l USING (route)
                 WHERE (e.status = 'pending' AND e.next_attempt_at <= now())
                    OR (e.status = 'delivering' AND e.lease_until < now())
                 ORDER BY e.next_attempt_at LIMIT 1 FOR UPDATE OF e SKIP LOCKED)
               UPDATE events e SET status = 'delivering', attempts = attempts + 1, lease_id = %s,
                      lease_until = now() + make_interval(secs => due.seconds)
               FROM due WHERE e.id = due.id RETURNING e.*""",
            (list(lease_seconds), list(lease_seconds.values()), uuid4()),
        )
        return rows[0] if rows else None

    async def finish_attempt(
        self,
        event: Row,
        outcome: Literal["delivered", "retry", "dead"],
        *,
        http_status: int | None,
        error: str | None,
        duration_ms: int,
        delay_seconds: float = 0,
    ) -> bool:
        """Saves the result. False means another worker took the event over, so this result is not applied."""
        status = "pending" if outcome == "retry" else outcome
        async with self.pool.connection() as conn:
            await conn.execute(
                """INSERT INTO attempts (event_id, number, outcome, http_status, error, duration_ms)
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                (event["id"], event["attempts"], outcome, http_status, error, duration_ms),
            )
            cursor = await conn.execute(
                """UPDATE events SET status = %s, last_error = %s, lease_id = NULL, lease_until = NULL,
                          next_attempt_at = now() + make_interval(secs => %s),
                          finished_at = CASE WHEN %s THEN NULL ELSE now() END
                   WHERE id = %s AND lease_id = %s""",
                (status, error, delay_seconds, outcome == "retry", event["id"], event["lease_id"]),
            )
            return bool(cursor.rowcount == 1)

    async def list_events(self, status: str | None, route: str | None, limit: int) -> list[Row]:
        return await self._rows(
            """SELECT id, route, idempotency_key, status, attempts, replays, last_error, received_at,
                      next_attempt_at, finished_at
               FROM events WHERE (%(status)s::text IS NULL OR status = %(status)s)
                 AND (%(route)s::text IS NULL OR route = %(route)s)
               ORDER BY received_at DESC LIMIT %(limit)s""",
            {"status": status, "route": route, "limit": limit},
        )

    async def get_event(self, event_id: UUID) -> Row | None:
        rows = await self._rows("SELECT * FROM events WHERE id = %s", (event_id,))
        if not rows:
            return None
        history = await self._rows(
            "SELECT number, outcome, http_status, error, duration_ms, at FROM attempts WHERE event_id = %s ORDER BY id",
            (event_id,),
        )
        event = rows[0] | {"history": history}
        del event["lease_id"], event["body_hash"]
        return event

    async def replay(self, event_id: UUID | None, route: str | None, limit: int, rate: float) -> list[UUID]:
        """Queues dead events again with their original key, spread out so a recovering system is not flooded."""
        rows = await self._rows(
            """WITH picked AS (
                 SELECT id, row_number() OVER (ORDER BY received_at) - 1 AS place FROM events
                 WHERE status = 'dead' AND (%(id)s::uuid IS NULL OR id = %(id)s)
                   AND (%(route)s::text IS NULL OR route = %(route)s)
                 ORDER BY received_at LIMIT %(limit)s)
               UPDATE events e SET status = 'pending', attempts = 0, replays = replays + 1, finished_at = NULL,
                      next_attempt_at = now() + make_interval(secs => picked.place / %(rate)s::float)
               FROM picked WHERE e.id = picked.id AND e.status = 'dead' RETURNING e.id""",
            {"id": event_id, "route": route, "limit": limit, "rate": rate},
        )
        return [row["id"] for row in rows]

    async def counts(self) -> list[Row]:
        return await self._rows(
            """SELECT route, status, count(*) AS n,
                      coalesce(extract(epoch FROM now() - min(received_at)), 0)::float AS oldest_seconds
               FROM events GROUP BY route, status"""
        )

    async def purge(self, days: int) -> int:
        """Deletes delivered events and finished steps. Dead events stay until someone decides."""
        rows = await self._rows(
            """WITH a AS (DELETE FROM events WHERE status = 'delivered'
                            AND finished_at < now() - make_interval(days => %(d)s) RETURNING 1),
                    b AS (DELETE FROM steps WHERE status = 'done'
                            AND updated_at < now() - make_interval(days => %(d)s) RETURNING 1)
               SELECT (SELECT count(*) FROM a) + (SELECT count(*) FROM b) AS n""",
            {"d": days},
        )
        return int(rows[0]["n"])

    # Steps

    async def claim_step(self, scope: str, key: str, lease_seconds: int, on_expired: str) -> Row:
        """Exactly one caller is told to run the step.

        If that caller died, nobody knows whether the side effect happened. "hold" leaves the step for a
        person; "retry" runs it again and suits steps that are safe to repeat.
        """
        claim = uuid4()
        won = await self._rows(
            """INSERT INTO steps (scope, key, status, claim_id, lease_until)
               VALUES (%(scope)s, %(key)s, 'claimed', %(claim)s, now() + make_interval(secs => %(lease)s))
               ON CONFLICT (scope, key) DO UPDATE
                 SET claim_id = excluded.claim_id, lease_until = excluded.lease_until, updated_at = now()
                 WHERE steps.status = 'claimed' AND steps.lease_until < now() AND %(retry)s
               RETURNING claim_id""",
            {
                "scope": scope,
                "key": key,
                "claim": claim,
                "lease": lease_seconds,
                "retry": on_expired == "retry",
            },
        )
        if won:
            return {"decision": "run", "claim_id": claim, "result": None}
        rows = await self._rows(
            "SELECT status, result, lease_until < now() AS expired FROM steps WHERE scope = %s AND key = %s",
            (scope, key),
        )
        if not rows:  # released between the two queries
            return {"decision": "busy", "claim_id": None, "result": None}
        if rows[0]["status"] == "done":
            return {"decision": "skip", "claim_id": None, "result": rows[0]["result"]}
        return {"decision": "unknown" if rows[0]["expired"] else "busy", "claim_id": None, "result": None}

    async def complete_step(self, scope: str, key: str, claim_id: UUID, result: Any) -> bool:
        rows = await self._rows(
            """UPDATE steps SET status = 'done', result = %s, updated_at = now()
               WHERE scope = %s AND key = %s AND claim_id = %s RETURNING 1 AS ok""",
            (Jsonb(result), scope, key, claim_id),
        )
        return bool(rows)

    async def release_step(self, scope: str, key: str, claim_id: UUID) -> bool:
        """For a step that certainly did not happen, for example when the API refused the request."""
        rows = await self._rows(
            """DELETE FROM steps WHERE scope = %s AND key = %s AND claim_id = %s AND status = 'claimed'
               RETURNING 1 AS ok""",
            (scope, key, claim_id),
        )
        return bool(rows)

    async def resolve_step(self, scope: str, key: str, happened: bool) -> bool:
        """A person checked the other system and says whether the side effect happened."""
        sql = (
            "UPDATE steps SET status = 'done', result = '{\"resolved_by\": \"person\"}', updated_at = now() "
            if happened
            else "DELETE FROM steps "
        )
        rows = await self._rows(
            sql + "WHERE scope = %s AND key = %s AND status = 'claimed' AND lease_until < now() RETURNING 1 AS ok",
            (scope, key),
        )
        return bool(rows)

    async def unknown_steps(self) -> list[Row]:
        return await self._rows(
            """SELECT scope, key, updated_at FROM steps WHERE status = 'claimed' AND lease_until < now()
               ORDER BY updated_at LIMIT 200"""
        )

    # Failures and alerts

    async def add_failure(self, f: Row) -> bool:
        rows = await self._rows(
            """INSERT INTO failures (workflow_id, workflow_name, execution_id, execution_url, node, message)
               VALUES (%(workflow_id)s, %(workflow_name)s, %(execution_id)s, %(execution_url)s, %(node)s, %(message)s)
               ON CONFLICT DO NOTHING RETURNING id""",
            f,
        )
        return bool(rows)

    async def list_failures(self, limit: int) -> list[Row]:
        return await self._rows("SELECT * FROM failures ORDER BY id DESC LIMIT %s", (limit,))

    async def take_alert_slot(self, fingerprint: str, cooldown: int) -> int | None:
        """Returns how many alerts were held back since the last one, or None while the cooldown runs."""
        rows = await self._rows(
            """WITH before AS (SELECT suppressed FROM alerts WHERE fingerprint = %(f)s),
               slot AS (
                 INSERT INTO alerts (fingerprint, last_sent) VALUES (%(f)s, now())
                 ON CONFLICT (fingerprint) DO UPDATE SET last_sent = now(), suppressed = 0
                   WHERE alerts.last_sent < now() - make_interval(secs => %(c)s)
                 RETURNING 1)
               SELECT coalesce((SELECT suppressed FROM before), 0) AS n FROM slot""",
            {"f": fingerprint, "c": cooldown},
        )
        if rows:
            return int(rows[0]["n"])
        await self._rows("UPDATE alerts SET suppressed = suppressed + 1 WHERE fingerprint = %s", (fingerprint,))
        return None
