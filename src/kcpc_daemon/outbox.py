"""Durable queue and authenticated, at-least-once Bot handoff."""

import asyncio
import logging

import aiosqlite
import httpx

from kcpc_daemon.config import BotConfig
from kcpc_daemon.events import NormalizedEvent

logger = logging.getLogger(__name__)


async def initialize(database: aiosqlite.Connection) -> None:
    await database.execute("PRAGMA journal_mode=WAL")
    await database.execute("PRAGMA busy_timeout=5000")
    await database.execute(
        "CREATE TABLE IF NOT EXISTS feed_cursors (feed_id TEXT PRIMARY KEY, token TEXT NOT NULL)"
    )
    await database.execute(
        "CREATE TABLE IF NOT EXISTS outbox (event_id TEXT PRIMARY KEY, community TEXT NOT NULL, payload TEXT NOT NULL)"
    )
    await database.commit()


async def record_event(
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    feed_id: str,
    token: str,
    event: NormalizedEvent | None,
    community: str | None,
    *,
    wakeup: asyncio.Event | None = None,
) -> None:
    queued = False
    async with lock:
        try:
            if event is not None and community is not None:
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
            async with (
                lock,
                database.execute(
                    "SELECT event_id, community, payload FROM outbox ORDER BY rowid LIMIT 1"
                ) as cursor,
            ):
                row = await cursor.fetchone()
            if row is None:
                await _wait_for(1.0, stop=stop, wakeup=wakeup)
                continue
            event_id, community, payload = row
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
