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

_INITIAL_BACKOFF_SECONDS = 1.0
_MAX_BACKOFF_SECONDS = 60.0
_REPLAY_MARKERS = {
    "_kcpc_replay_start": True,
    "_kcpc_replay_end": False,
}


def reject_constant(value: str) -> None:
    """Reject non-standard JSON constants such as NaN and Infinity."""
    raise ValueError(f"Invalid JSON constant: {value}")


async def _load_feed_url(
    feed: FeedConfig, database: aiosqlite.Connection, lock: asyncio.Lock
) -> httpx.URL:
    """Build the feed stream URL with the saved resume cursor if present."""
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
    return url


def _log_feed_error(feed_id: str, exc: Exception) -> None:
    """Log a stream or parsing error with HTTP status when available."""
    if isinstance(exc, httpx.HTTPStatusError):
        logger.warning(
            "Feed error feed_id=%s error=%s status=%s",
            feed_id,
            type(exc).__name__,
            exc.response.status_code,
        )
    else:
        logger.warning("Feed error feed_id=%s error=%s", feed_id, type(exc).__name__)


async def _process_line(  # pylint: disable=too-many-arguments
    line: bytes,
    feed: FeedConfig,
    database: aiosqlite.Connection,
    routes: list[RouteConfig],
    lock: asyncio.Lock,
    *,
    monitor: Monitor | None,
    wakeup: asyncio.Event | None,
) -> None:
    """Validate and persist a single NDJSON line from the upstream feed."""
    if len(line) > MAX_EVENT_LINE_BYTES:
        raise ValueError("Feed event line too long")
    if not line.strip():
        if monitor is not None:
            monitor.touch(feed.id)
        return

    raw = json.loads(line.decode("utf-8"), parse_constant=reject_constant)
    if (
        feed.catch_up
        and isinstance(raw, dict)
        and "token" not in raw
        and raw.get("type") in _REPLAY_MARKERS
    ):
        active = _REPLAY_MARKERS[raw["type"]]
        await set_catch_up(database, lock, feed.id, active, wakeup=wakeup)
        if monitor is not None:
            monitor.touch(feed.id)
        return

    event = FeedEvent.model_validate(raw)
    normalized = normalize(feed.id, event, feed.source)
    communities = route(normalized, routes) if normalized else []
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
        "Feed event received competition_id=%s object_id=%s type=%s "
        "community=%s event_id=%s",
        feed.id,
        event.id,
        event.type,
        communities,
        normalized.event_id if normalized else None,
    )
    if monitor is not None:
        monitor.touch(feed.id)


async def _consume_response(  # pylint: disable=too-many-arguments
    response: httpx.Response,
    feed: FeedConfig,
    database: aiosqlite.Connection,
    routes: list[RouteConfig],
    lock: asyncio.Lock,
    *,
    monitor: Monitor | None,
    wakeup: asyncio.Event | None,
) -> bool:
    """Read and process NDJSON lines from an open response; return True if any line succeeded."""
    response.raise_for_status()
    if response.headers.get("content-encoding", "identity").lower() != "identity":
        raise ValueError("Compressed feed response")
    if monitor is not None:
        monitor.connected.add(feed.id)
        monitor.active.discard(feed.id)

    saw_line = False
    buffer = b""
    async for chunk in response.aiter_bytes():
        buffer += chunk
        while b"\n" in buffer:
            line, buffer = buffer.split(b"\n", 1)
            await _process_line(
                line,
                feed,
                database,
                routes,
                lock,
                monitor=monitor,
                wakeup=wakeup,
            )
            saw_line = True
        if len(buffer) > MAX_EVENT_LINE_BYTES:
            raise ValueError("Feed event line too long")
    return saw_line


async def run_feed(  # pylint: disable=too-many-arguments
    feed: FeedConfig,
    database: aiosqlite.Connection,
    routes: list[RouteConfig] | None = None,
    lock: asyncio.Lock | None = None,
    monitor: Monitor | None = None,
    *,
    wakeup: asyncio.Event | None = None,
) -> None:
    """Reconnect forever; only validated events advance the durable cursor."""
    delay = _INITIAL_BACKOFF_SECONDS
    lock = lock or asyncio.Lock()
    active_routes = routes or []
    timeout = httpx.Timeout(10.0, read=feed.read_timeout_seconds)
    async with httpx.AsyncClient(timeout=timeout) as client:
        while True:
            url = await _load_feed_url(feed, database, lock)
            try:
                async with client.stream(
                    "GET", url, headers={"Accept-Encoding": "identity"}
                ) as response:
                    if await _consume_response(
                        response,
                        feed,
                        database,
                        active_routes,
                        lock,
                        monitor=monitor,
                        wakeup=wakeup,
                    ):
                        delay = _INITIAL_BACKOFF_SECONDS
                logger.warning("Feed disconnected feed_id=%s", feed.id)
            except (
                httpx.HTTPError,
                UnicodeDecodeError,
                ValueError,
                RecursionError,
            ) as exc:
                _log_feed_error(feed.id, exc)
            finally:
                if monitor is not None:
                    monitor.connected.discard(feed.id)
                    monitor.active.discard(feed.id)
            await asyncio.sleep(delay)
            delay = min(delay * 2, _MAX_BACKOFF_SECONDS)
