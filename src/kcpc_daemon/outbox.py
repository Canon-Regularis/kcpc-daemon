"""Durable queue and authenticated, at-least-once Bot handoff."""

import asyncio
import hashlib
import itertools
import json
import logging
import time

import aiosqlite
import httpx

from kcpc_daemon.config import BotConfig
from kcpc_daemon.events import TELEMETRY_TYPES, NormalizedEvent
from kcpc_daemon.monitor import Monitor

logger = logging.getLogger(__name__)
MAX_SNAPSHOT_ITEMS = 500
MAX_SNAPSHOT_BYTES = 256 * 1024


def _new_snapshot_payload(event: NormalizedEvent) -> str:
    return event.model_copy(
        update={"data": {"count": 1, "items": {event.object_id: event.data}}}
    ).model_dump_json()


def _merge_snapshot_payload(
    existing_payload: str, event: NormalizedEvent
) -> str | None:
    payload = json.loads(existing_payload)
    data = payload["data"]
    items = data["items"]
    if event.object_id not in items and len(items) >= MAX_SNAPSHOT_ITEMS:
        return None
    items[event.object_id] = event.data
    data["count"] = int(data["count"]) + 1
    serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if len(serialized.encode("utf-8")) > MAX_SNAPSHOT_BYTES and len(items) > 1:
        return None
    return serialized


async def initialize(database: aiosqlite.Connection) -> None:
    await database.execute("PRAGMA journal_mode=WAL")
    await database.execute("PRAGMA busy_timeout=5000")
    await database.execute(
        "CREATE TABLE IF NOT EXISTS feed_cursors (feed_id TEXT PRIMARY KEY, token TEXT NOT NULL)"
    )
    await database.execute(
        "CREATE TABLE IF NOT EXISTS outbox (event_id TEXT NOT NULL, community TEXT NOT NULL, payload TEXT NOT NULL, available_at REAL NOT NULL DEFAULT 0, aggregate_key TEXT, delivery_key TEXT NOT NULL, PRIMARY KEY(event_id, community))"
    )
    async with database.execute("PRAGMA table_info(outbox)") as cursor:
        columns = {row[1] for row in await cursor.fetchall()}
    if "available_at" not in columns:
        await database.execute(
            "ALTER TABLE outbox ADD COLUMN available_at REAL NOT NULL DEFAULT 0"
        )
    if "aggregate_key" not in columns:
        await database.execute("ALTER TABLE outbox ADD COLUMN aggregate_key TEXT")
    if "delivery_key" not in columns:
        await database.execute("BEGIN")
        try:
            await database.execute("ALTER TABLE outbox RENAME TO old_outbox")
            await database.execute(
                "CREATE TABLE outbox (event_id TEXT NOT NULL, community TEXT NOT NULL, payload TEXT NOT NULL, available_at REAL NOT NULL DEFAULT 0, aggregate_key TEXT, delivery_key TEXT NOT NULL, PRIMARY KEY(event_id, community))"
            )
            await database.execute(
                "INSERT INTO outbox (event_id, community, payload, available_at, aggregate_key, delivery_key) "
                "SELECT event_id, community, payload, available_at, aggregate_key, event_id FROM old_outbox ORDER BY rowid"
            )
            await database.execute("DROP TABLE old_outbox")
            await database.commit()
        except BaseException:
            await database.rollback()
            raise
    await database.execute(
        "CREATE INDEX IF NOT EXISTS idx_outbox_community ON outbox (community)"
    )
    await database.execute(
        "CREATE INDEX IF NOT EXISTS idx_outbox_aggregate ON outbox (aggregate_key, available_at)"
    )
    await database.execute(
        "CREATE TABLE IF NOT EXISTS telemetry_seen (event_id TEXT NOT NULL, community TEXT NOT NULL, PRIMARY KEY(event_id, community))"
    )
    async with database.execute("PRAGMA table_info(telemetry_seen)") as cursor:
        seen_columns = {row[1] for row in await cursor.fetchall()}
    if "community" not in seen_columns:
        await database.execute("BEGIN")
        try:
            await database.execute(
                "ALTER TABLE telemetry_seen RENAME TO old_telemetry_seen"
            )
            await database.execute(
                "CREATE TABLE telemetry_seen (event_id TEXT NOT NULL, community TEXT NOT NULL, PRIMARY KEY(event_id, community))"
            )
            await database.execute(
                "INSERT INTO telemetry_seen (event_id, community) SELECT event_id, '' FROM old_telemetry_seen"
            )
            await database.execute("DROP TABLE old_telemetry_seen")
            await database.commit()
        except BaseException:
            await database.rollback()
            raise
    await database.execute(
        "INSERT OR IGNORE INTO telemetry_seen (event_id, community) SELECT event_id, community FROM outbox WHERE aggregate_key IS NOT NULL"
    )
    await database.commit()


def delivery_key(event_id: str, community: str) -> str:
    return hashlib.sha256(
        json.dumps([event_id, community], ensure_ascii=False).encode()
    ).hexdigest()


async def record_event(
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    feed_id: str,
    token: str,
    event: NormalizedEvent | None,
    communities: list[str],
    aggregation_seconds: int = 60,
    *,
    wakeup: asyncio.Event | None = None,
) -> None:
    queued = False
    async with lock:
        try:
            for community in communities if event is not None else []:
                assert event is not None
                if event.source == "bachelier" and event.type in TELEMETRY_TYPES:
                    async with database.execute(
                        "SELECT 1 FROM telemetry_seen WHERE event_id = ? AND community = ''",
                        (event.event_id,),
                    ) as cursor:
                        if await cursor.fetchone() is not None:
                            continue
                    async with database.execute(
                        "INSERT OR IGNORE INTO telemetry_seen (event_id, community) VALUES (?, ?)",
                        (event.event_id, community),
                    ) as cursor:
                        if cursor.rowcount != 1:
                            continue
                    now = time.time()
                    key = json.dumps([feed_id, community, event.type])
                    async with database.execute(
                        "SELECT event_id, payload FROM outbox WHERE aggregate_key = ? AND available_at > ? ORDER BY rowid LIMIT 1",
                        (key, now),
                    ) as cursor:
                        existing = await cursor.fetchone()
                    merged = (
                        _merge_snapshot_payload(existing[1], event)
                        if existing is not None
                        else None
                    )
                    if existing is not None and merged is not None:
                        await database.execute(
                            "UPDATE outbox SET payload = ? WHERE event_id = ? AND community = ?",
                            (merged, existing[0], community),
                        )
                    else:
                        if existing is not None:
                            await database.execute(
                                "UPDATE outbox SET available_at = ?, aggregate_key = NULL WHERE event_id = ? AND community = ?",
                                (now, existing[0], community),
                            )
                            queued = True
                        await database.execute(
                            "INSERT OR IGNORE INTO outbox (event_id, community, payload, available_at, aggregate_key, delivery_key) VALUES (?, ?, ?, ?, ?, ?)",
                            (
                                event.event_id,
                                community,
                                _new_snapshot_payload(event),
                                now + aggregation_seconds,
                                key,
                                delivery_key(event.event_id, community),
                            ),
                        )
                else:
                    await database.execute(
                        "INSERT OR IGNORE INTO outbox (event_id, community, payload, delivery_key) VALUES (?, ?, ?, ?)",
                        (
                            event.event_id,
                            community,
                            event.model_dump_json(),
                            delivery_key(event.event_id, community),
                        ),
                    )
                    queued = True
            await database.execute(
                "INSERT INTO feed_cursors (feed_id, token) VALUES (?, ?) "
                "ON CONFLICT(feed_id) DO UPDATE SET token = excluded.token",
                (feed_id, token),
            )
            await database.commit()
        except BaseException:
            await database.rollback()
            raise
    if queued and wakeup is not None:
        wakeup.set()


async def _wait_for(
    timeout: float,
    stop: asyncio.Event | None = None,
    wakeup: asyncio.Event | None = None,
) -> None:
    events = [event for event in (stop, wakeup) if event is not None]
    if not events:
        await asyncio.sleep(timeout)
        return
    if any(event.is_set() for event in events):
        return
    waiters = [asyncio.create_task(event.wait()) for event in events]
    try:
        await asyncio.wait(
            waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        for waiter in waiters:
            waiter.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)


async def deliver(
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    bot: BotConfig,
    monitor: Monitor | None = None,
    *,
    wakeup: asyncio.Event | None = None,
    stop: asyncio.Event | None = None,
) -> None:
    retries: dict[str, float] = {}
    in_flight: set[str] = set()
    last_attempt: dict[str, int] = {}
    sequence = itertools.count()
    async with httpx.AsyncClient(timeout=10.0) as client:

        async def worker() -> None:
            while stop is None or not stop.is_set():
                async with lock:
                    now = time.time()
                    async with database.execute(
                        "SELECT o.event_id, o.community, o.payload, o.delivery_key, o.aggregate_key "
                        "FROM outbox AS o WHERE o.available_at <= ? AND NOT EXISTS "
                        "(SELECT 1 FROM outbox AS earlier WHERE earlier.community = o.community "
                        "AND earlier.rowid < o.rowid "
                        "AND (earlier.aggregate_key IS NULL OR earlier.available_at <= ?)) "
                        "ORDER BY o.rowid",
                        (now, now),
                    ) as cursor:
                        rows = await cursor.fetchall()
                    row = min(
                        (row for row in rows if row[1] not in in_flight),
                        key=lambda row: last_attempt.get(row[1], -1),
                        default=None,
                    )
                    if row is not None:
                        if row[4] is not None:
                            await database.execute(
                                "UPDATE outbox SET aggregate_key = NULL WHERE event_id = ? AND community = ?",
                                (row[0], row[1]),
                            )
                            await database.commit()
                        in_flight.add(row[1])
                        last_attempt[row[1]] = next(sequence)
                    elif wakeup is not None:
                        wakeup.clear()
                if row is None:
                    await _wait_for(1.0, stop=stop, wakeup=wakeup)
                    continue
                event_id, community, payload, key, _aggregate_key = row
                try:
                    try:
                        response = await client.post(
                            str(bot.url),
                            content=payload,
                            headers={
                                "Authorization": f"Bearer {bot.token.get_secret_value()}",
                                "Idempotency-Key": key,
                                "X-Community-Key": community,
                                "Content-Type": "application/json",
                            },
                        )
                        response.raise_for_status()
                    except httpx.HTTPError as exc:
                        if monitor is not None:
                            monitor.handoff_failures += 1
                        if isinstance(exc, httpx.HTTPStatusError):
                            logger.warning(
                                "Bot delivery failed event_id=%s community=%s error=%s status=%s",
                                event_id,
                                community,
                                type(exc).__name__,
                                exc.response.status_code,
                            )
                        else:
                            logger.warning(
                                "Bot delivery failed event_id=%s community=%s error=%s",
                                event_id,
                                community,
                                type(exc).__name__,
                            )
                        delay = min(retries.get(key, 0.5) * 2, 60.0)
                        retries[key] = delay
                        async with lock:
                            await database.execute(
                                "UPDATE outbox SET available_at = ?, aggregate_key = NULL WHERE event_id = ? AND community = ?",
                                (time.time() + delay, event_id, community),
                            )
                            await database.commit()
                        continue
                    async with lock:
                        await database.execute(
                            "DELETE FROM outbox WHERE event_id = ? AND community = ?",
                            (event_id, community),
                        )
                        await database.commit()
                    logger.info(
                        "Bot delivery succeeded event_id=%s community=%s",
                        event_id,
                        community,
                    )
                    retries.pop(key, None)
                finally:
                    async with lock:
                        in_flight.remove(community)

        async with asyncio.TaskGroup() as group:
            for _ in range(4):
                group.create_task(worker())
