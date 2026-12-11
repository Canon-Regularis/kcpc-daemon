"""Consume CLICS-style feeds and persist their resume tokens."""

import asyncio
import json
import logging

import aiosqlite
import httpx

from kcpc_daemon.config import FeedConfig, RouteConfig
from kcpc_daemon.events import FeedEvent, normalize, route
from kcpc_daemon.monitor import Monitor
from kcpc_daemon.outbox import record_event, set_catch_up

logger = logging.getLogger(__name__)
MAX_EVENT_LINE_BYTES = 1024 * 1024


def reject_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


async def run_feed(
    feed: FeedConfig,
    database: aiosqlite.Connection,
    routes: list[RouteConfig] | None = None,
    lock: asyncio.Lock | None = None,
    monitor: Monitor | None = None,
    *,
    wakeup: asyncio.Event | None = None,
) -> None:
    """Reconnect forever; only validated events advance the durable cursor."""
    delay = 1.0
    lock = lock or asyncio.Lock()
    timeout = httpx.Timeout(10.0, read=feed.read_timeout_seconds)
    async with httpx.AsyncClient(timeout=timeout) as client:
        while True:
            async with (
                lock,
                database.execute(
                    "SELECT token FROM feed_cursors WHERE feed_id = ?", (feed.id,)
                ) as cursor,
            ):
                row = await cursor.fetchone()
            url = httpx.URL(str(feed.url))
            if row:
                url = url.copy_set_param("since_token", row[0])
            try:
                async with client.stream(
                    "GET", url, headers={"Accept-Encoding": "identity"}
                ) as response:
                    response.raise_for_status()
                    if (
                        response.headers.get("content-encoding", "identity").lower()
                        != "identity"
                    ):
                        raise ValueError("Compressed feed response")
                    if monitor is not None:
                        monitor.connected.add(feed.id)
                        monitor.active.discard(feed.id)
                    buffer = b""
                    async for chunk in response.aiter_bytes():
                        buffer += chunk
                        while b"\n" in buffer:
                            line, buffer = buffer.split(b"\n", 1)
                            if len(line) > MAX_EVENT_LINE_BYTES:
                                raise ValueError("Feed event line too long")
                            if not line.strip():
                                if monitor is not None:
                                    monitor.touch(feed.id)
                                delay = 1.0
                                continue
                            raw = json.loads(
                                line.decode("utf-8"), parse_constant=reject_constant
                            )
                            if (
                                feed.catch_up
                                and isinstance(raw, dict)
                                and "token" not in raw
                                and raw.get("type") == "_kcpc_replay_start"
                            ):
                                await set_catch_up(
                                    database, lock, feed.id, True, wakeup=wakeup
                                )
                                if monitor is not None:
                                    monitor.touch(feed.id)
                                delay = 1.0
                                continue
                            if (
                                feed.catch_up
                                and isinstance(raw, dict)
                                and "token" not in raw
                                and raw.get("type") == "_kcpc_replay_end"
                            ):
                                await set_catch_up(
                                    database, lock, feed.id, False, wakeup=wakeup
                                )
                                if monitor is not None:
                                    monitor.touch(feed.id)
                                delay = 1.0
                                continue
                            event = FeedEvent.model_validate(raw)
                            normalized = normalize(feed.id, event, feed.source)
                            communities = (
                                route(normalized, routes or []) if normalized else []
                            )
                            await record_event(
                                database,
                                lock,
                                feed.id,
                                event.token,
                                normalized,
                                communities,
                                feed.aggregation_seconds,
                                feed.catch_up,
                                wakeup=wakeup,
                            )
                            logger.info(
                                "Feed event received competition_id=%s object_id=%s type=%s community=%s event_id=%s",
                                feed.id,
                                event.id,
                                event.type,
                                communities,
                                normalized.event_id if normalized else None,
                            )
                            if monitor is not None:
                                monitor.touch(feed.id)
                            delay = 1.0
                        if len(buffer) > MAX_EVENT_LINE_BYTES:
                            raise ValueError("Feed event line too long")
                logger.warning("Feed disconnected feed_id=%s", feed.id)
            except (
                httpx.HTTPError,
                UnicodeDecodeError,
                ValueError,
                RecursionError,
            ) as exc:
                if isinstance(exc, httpx.HTTPStatusError):
                    logger.warning(
                        "Feed error feed_id=%s error=%s status=%s",
                        feed.id,
                        type(exc).__name__,
                        exc.response.status_code,
                    )
                else:
                    logger.warning(
                        "Feed error feed_id=%s error=%s", feed.id, type(exc).__name__
                    )
            finally:
                if monitor is not None:
                    monitor.connected.discard(feed.id)
                    monitor.active.discard(feed.id)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60.0)
