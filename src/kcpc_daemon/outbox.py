"""Durable queue and authenticated, at-least-once Bot handoff."""

import asyncio
import json
import logging
import time

import aiosqlite
import httpx

from kcpc_daemon.config import BotConfig
from kcpc_daemon.events import TELEMETRY_TYPES, NormalizedEvent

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
        "CREATE TABLE IF NOT EXISTS outbox (event_id TEXT PRIMARY KEY, community TEXT NOT NULL, payload TEXT NOT NULL)"
    )
    async with database.execute("PRAGMA table_info(outbox)") as cursor:
        columns = {row[1] for row in await cursor.fetchall()}
    if "available_at" not in columns:
        await database.execute(
            "ALTER TABLE outbox ADD COLUMN available_at REAL NOT NULL DEFAULT 0"
        )
    if "aggregate_key" not in columns:
        await database.execute("ALTER TABLE outbox ADD COLUMN aggregate_key TEXT")
    await database.execute(
        "CREATE INDEX IF NOT EXISTS idx_outbox_aggregate ON outbox (aggregate_key, available_at)"
    )
    await database.execute(
        "CREATE TABLE IF NOT EXISTS telemetry_seen (event_id TEXT PRIMARY KEY)"
    )
    await database.execute(
        "INSERT OR IGNORE INTO telemetry_seen SELECT event_id FROM outbox WHERE aggregate_key IS NOT NULL"
    )
    await database.commit()


async def record_event(
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    feed_id: str,
    token: str,
    event: NormalizedEvent | None,
    community: str | None,
    aggregation_seconds: int = 60,
    *,
    wakeup: asyncio.Event | None = None,
) -> None:
    queued = False
    async with lock:
        try:
            if event is not None and community is not None:
                if event.source == "bachelier" and event.type in TELEMETRY_TYPES:
                    async with database.execute(
                        "INSERT OR IGNORE INTO telemetry_seen (event_id) VALUES (?)",
                        (event.event_id,),
                    ) as cursor:
                        unseen = cursor.rowcount == 1
                    if not unseen:
                        await database.execute(
                            "INSERT INTO feed_cursors (feed_id, token) VALUES (?, ?) "
                            "ON CONFLICT(feed_id) DO UPDATE SET token = excluded.token",
                            (feed_id, token),
                        )
                        await database.commit()
                        return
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
                            "UPDATE outbox SET payload = ? WHERE event_id = ?",
                            (merged, existing[0]),
                        )
                    else:
                        if existing is not None:
                            await database.execute(
                                "UPDATE outbox SET available_at = ?, aggregate_key = NULL WHERE event_id = ?",
                                (now, existing[0]),
                            )
                            queued = True
                        await database.execute(
                            "INSERT OR IGNORE INTO outbox (event_id, community, payload, available_at, aggregate_key) VALUES (?, ?, ?, ?, ?)",
                            (
                                event.event_id,
                                community,
                                _new_snapshot_payload(event),
                                now + aggregation_seconds,
                                key,
                            ),
                        )
                else:
                    await database.execute(
                        "INSERT OR IGNORE INTO outbox (event_id, community, payload) VALUES (?, ?, ?)",
                        (event.event_id, community, event.model_dump_json()),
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
        if wakeup is not None:
            wakeup.clear()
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
    if wakeup is not None:
        wakeup.clear()


async def deliver(
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    bot: BotConfig,
    *,
    wakeup: asyncio.Event | None = None,
    stop: asyncio.Event | None = None,
) -> None:
    delay = 1.0
    async with httpx.AsyncClient(timeout=10.0) as client:
        while stop is None or not stop.is_set():
            async with lock:
                async with database.execute(
                    "SELECT event_id, community, payload, aggregate_key FROM outbox WHERE available_at <= ? ORDER BY rowid LIMIT 1",
                    (time.time(),),
                ) as cursor:
                    row = await cursor.fetchone()
                if row is not None and row[3] is not None:
                    await database.execute(
                        "UPDATE outbox SET aggregate_key = NULL WHERE event_id = ?",
                        (row[0],),
                    )
                    await database.commit()
            if row is None:
                await _wait_for(1.0, stop=stop, wakeup=wakeup)
                continue
            event_id, community, payload, _aggregate_key = row
            try:
                response = await client.post(
                    str(bot.url),
                    content=payload,
                    headers={
                        "Authorization": f"Bearer {bot.token.get_secret_value()}",
                        "Idempotency-Key": event_id,
                        "X-Community-Key": community,
                        "Content-Type": "application/json",
                    },
                )
                response.raise_for_status()
            except httpx.HTTPError as exc:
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
                await _wait_for(delay, stop=stop)
                delay = min(delay * 2, 60.0)
                continue
            async with lock:
                await database.execute(
                    "DELETE FROM outbox WHERE event_id = ?", (event_id,)
                )
                await database.commit()
            logger.info(
                "Bot delivery succeeded event_id=%s community=%s", event_id, community
            )
            delay = 1.0
