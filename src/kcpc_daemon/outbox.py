"""Durable SQLite outbox and authenticated, at-least-once Bot handoff."""

import asyncio
import hashlib
import itertools
import json
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass, field

import aiosqlite
import httpx

from kcpc_daemon.config import BotConfig
from kcpc_daemon.events import TELEMETRY_TYPES, NormalizedEvent
from kcpc_daemon.monitor import Monitor

logger = logging.getLogger(__name__)
MAX_SNAPSHOT_ITEMS = 500
MAX_SNAPSHOT_BYTES = 256 * 1024

_DELIVERY_WORKERS = 4
_POLL_INTERVAL_SECONDS = 1.0
_MAX_RETRY_DELAY_SECONDS = 60.0

_FEED_CURSORS_DDL = (
    "CREATE TABLE IF NOT EXISTS feed_cursors "
    "(feed_id TEXT PRIMARY KEY, token TEXT NOT NULL)"
)
_OUTBOX_COLUMNS = (
    "event_id TEXT NOT NULL, "
    "community TEXT NOT NULL, "
    "payload TEXT NOT NULL, "
    "available_at REAL NOT NULL DEFAULT 0, "
    "aggregate_key TEXT, "
    "delivery_key TEXT NOT NULL, "
    "PRIMARY KEY(event_id, community)"
)
_TELEMETRY_SEEN_COLUMNS = (
    "event_id TEXT NOT NULL, community TEXT NOT NULL, PRIMARY KEY(event_id, community)"
)
_CATCH_UP_SNAPSHOTS_COLUMNS = (
    "feed_id TEXT NOT NULL, "
    "community TEXT NOT NULL, "
    "event_type TEXT NOT NULL, "
    "chunk INTEGER NOT NULL DEFAULT 0, "
    "event_id TEXT NOT NULL, "
    "payload TEXT NOT NULL, "
    "PRIMARY KEY(feed_id, community, event_type, chunk)"
)

_DELIVERABLE_QUERY = (
    "SELECT o.event_id, o.community, o.payload, o.delivery_key, o.aggregate_key "
    "FROM outbox AS o WHERE o.available_at <= ? AND NOT EXISTS ("
    "SELECT 1 FROM outbox AS earlier WHERE earlier.community = o.community "
    "AND earlier.rowid < o.rowid "
    "AND (earlier.aggregate_key IS NULL OR earlier.available_at <= ?)"
    ") ORDER BY o.rowid"
)


@dataclass
class _DeliveryState:
    """Shared coordinator state across concurrent delivery workers."""

    retries: dict[str, float] = field(default_factory=dict)
    in_flight: set[str] = field(default_factory=set)
    last_attempt: dict[str, int] = field(default_factory=dict)
    sequence: Iterator[int] = field(default_factory=itertools.count)


def _new_snapshot_payload(event: NormalizedEvent) -> str:
    """Build a fresh telemetry snapshot JSON payload seeded by a single event."""
    return event.model_copy(
        update={"data": {"count": 1, "items": {event.object_id: event.data}}}
    ).model_dump_json()


def _merge_snapshot_payload(
    existing_payload: str, event: NormalizedEvent
) -> str | None:
    """Merge an event into a snapshot JSON string, or return None if full."""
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


async def _table_columns(database: aiosqlite.Connection, table: str) -> set[str]:
    """Return the column names currently present on a SQLite table."""
    async with database.execute(f"PRAGMA table_info({table})") as cursor:
        return {row[1] for row in await cursor.fetchall()}


async def _rebuild_table(
    database: aiosqlite.Connection, table: str, columns_ddl: str, copy_sql: str
) -> None:
    """Atomically migrate a table by renaming, recreating, copying, and dropping."""
    backup = f"old_{table}"
    await database.execute("BEGIN")
    try:
        await database.execute(f"ALTER TABLE {table} RENAME TO {backup}")
        await database.execute(f"CREATE TABLE {table} ({columns_ddl})")
        await database.execute(copy_sql)
        await database.execute(f"DROP TABLE {backup}")
        await database.commit()
    except BaseException:
        await database.rollback()
        raise


async def _migrate_outbox(database: aiosqlite.Connection) -> None:
    """Create or migrate the outbox table and its secondary indexes."""
    await database.execute(f"CREATE TABLE IF NOT EXISTS outbox ({_OUTBOX_COLUMNS})")
    columns = await _table_columns(database, "outbox")
    if "available_at" not in columns:
        await database.execute(
            "ALTER TABLE outbox ADD COLUMN available_at REAL NOT NULL DEFAULT 0"
        )
    if "aggregate_key" not in columns:
        await database.execute("ALTER TABLE outbox ADD COLUMN aggregate_key TEXT")
    if "delivery_key" not in columns:
        await _rebuild_table(
            database,
            "outbox",
            _OUTBOX_COLUMNS,
            "INSERT INTO outbox "
            "(event_id, community, payload, available_at, aggregate_key, delivery_key) "
            "SELECT event_id, community, payload, available_at, aggregate_key, event_id "
            "FROM old_outbox ORDER BY rowid",
        )
    await database.execute(
        "CREATE INDEX IF NOT EXISTS idx_outbox_community ON outbox (community)"
    )
    await database.execute(
        "CREATE INDEX IF NOT EXISTS idx_outbox_aggregate "
        "ON outbox (aggregate_key, available_at)"
    )


async def _migrate_telemetry_tables(database: aiosqlite.Connection) -> None:
    """Create or migrate telemetry deduplication and downtime catch-up tables."""
    await database.execute(
        f"CREATE TABLE IF NOT EXISTS telemetry_seen ({_TELEMETRY_SEEN_COLUMNS})"
    )
    if "community" not in await _table_columns(database, "telemetry_seen"):
        await _rebuild_table(
            database,
            "telemetry_seen",
            _TELEMETRY_SEEN_COLUMNS,
            "INSERT INTO telemetry_seen (event_id, community) "
            "SELECT event_id, '' FROM old_telemetry_seen",
        )

    await database.execute(
        "CREATE TABLE IF NOT EXISTS catch_up_feeds (feed_id TEXT PRIMARY KEY)"
    )
    await database.execute(
        f"CREATE TABLE IF NOT EXISTS catch_up_snapshots ({_CATCH_UP_SNAPSHOTS_COLUMNS})"
    )
    if "chunk" not in await _table_columns(database, "catch_up_snapshots"):
        await _rebuild_table(
            database,
            "catch_up_snapshots",
            _CATCH_UP_SNAPSHOTS_COLUMNS,
            "INSERT INTO catch_up_snapshots "
            "(feed_id, community, event_type, chunk, event_id, payload) "
            "SELECT feed_id, community, event_type, 0, event_id, payload "
            "FROM old_catch_up_snapshots",
        )
    await database.execute(
        "INSERT OR IGNORE INTO telemetry_seen (event_id, community) "
        "SELECT event_id, community FROM outbox WHERE aggregate_key IS NOT NULL"
    )


async def initialize(database: aiosqlite.Connection) -> None:
    """Configure SQLite durability pragmas and ensure all tables exist."""
    await database.execute("PRAGMA journal_mode=WAL")
    await database.execute("PRAGMA busy_timeout=5000")
    await database.execute(_FEED_CURSORS_DDL)
    await _migrate_outbox(database)
    await _migrate_telemetry_tables(database)
    await database.commit()


def delivery_key(event_id: str, community: str) -> str:
    """Derive a stable per-community idempotency key for Bot delivery."""
    return hashlib.sha256(
        json.dumps([event_id, community], ensure_ascii=False).encode()
    ).hexdigest()


async def set_catch_up(
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    feed_id: str,
    active: bool,
    *,
    wakeup: asyncio.Event | None = None,
) -> None:
    """Persist replay boundaries and atomically release finished summaries."""
    released = False
    async with lock:
        try:
            if active:
                await database.execute(
                    "INSERT OR IGNORE INTO catch_up_feeds VALUES (?)", (feed_id,)
                )
            else:
                released = await _release_catch_up_snapshots(database, feed_id)
            await database.commit()
        except BaseException:
            await database.rollback()
            raise
    if released and wakeup is not None:
        wakeup.set()


async def _release_catch_up_snapshots(
    database: aiosqlite.Connection, feed_id: str
) -> bool:
    """Move all catch-up snapshots for a feed into the outbox and clear markers."""
    async with database.execute(
        "SELECT event_id, community, payload FROM catch_up_snapshots "
        "WHERE feed_id = ? ORDER BY community, event_type, chunk",
        (feed_id,),
    ) as cursor:
        snapshots = await cursor.fetchall()
    for event_id, community, payload in snapshots:
        await database.execute(
            "INSERT OR IGNORE INTO outbox "
            "(event_id, community, payload, delivery_key) VALUES (?, ?, ?, ?)",
            (event_id, community, payload, delivery_key(event_id, community)),
        )
    await database.execute(
        "DELETE FROM catch_up_snapshots WHERE feed_id = ?", (feed_id,)
    )
    await database.execute("DELETE FROM catch_up_feeds WHERE feed_id = ?", (feed_id,))
    return bool(snapshots)


async def _claim_unseen_telemetry(
    database: aiosqlite.Connection, event_id: str, community: str
) -> bool:
    """Record a telemetry event ID for a community and return True if unseen."""
    async with database.execute(
        "SELECT 1 FROM telemetry_seen WHERE event_id = ? AND community = ''",
        (event_id,),
    ) as cursor:
        if await cursor.fetchone() is not None:
            return False
    async with database.execute(
        "INSERT OR IGNORE INTO telemetry_seen (event_id, community) VALUES (?, ?)",
        (event_id, community),
    ) as cursor:
        return cursor.rowcount == 1


async def _upsert_catch_up_snapshot(
    database: aiosqlite.Connection,
    feed_id: str,
    community: str,
    event: NormalizedEvent,
) -> None:
    """Append a telemetry event to the active catch-up snapshot chunk."""
    async with database.execute(
        "SELECT chunk, payload FROM catch_up_snapshots "
        "WHERE feed_id = ? AND community = ? AND event_type = ? "
        "ORDER BY chunk DESC LIMIT 1",
        (feed_id, community, event.type),
    ) as cursor:
        existing = await cursor.fetchone()
    merged = (
        _merge_snapshot_payload(existing[1], event) if existing is not None else None
    )
    if existing is not None and merged is not None:
        await database.execute(
            "UPDATE catch_up_snapshots SET payload = ? "
            "WHERE feed_id = ? AND community = ? AND event_type = ? AND chunk = ?",
            (merged, feed_id, community, event.type, existing[0]),
        )
        return
    next_chunk = int(existing[0]) + 1 if existing is not None else 0
    await database.execute(
        "INSERT INTO catch_up_snapshots "
        "(feed_id, community, event_type, chunk, event_id, payload) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (
            feed_id,
            community,
            event.type,
            next_chunk,
            event.event_id,
            _new_snapshot_payload(event),
        ),
    )


async def _upsert_live_snapshot(
    database: aiosqlite.Connection,
    feed_id: str,
    community: str,
    event: NormalizedEvent,
    aggregation_seconds: int,
) -> bool:
    """Merge a telemetry event into an open live snapshot; return True if sealed."""
    now = time.time()
    key = json.dumps([feed_id, community, event.type])
    async with database.execute(
        "SELECT event_id, payload FROM outbox "
        "WHERE aggregate_key = ? AND available_at > ? ORDER BY rowid LIMIT 1",
        (key, now),
    ) as cursor:
        existing = await cursor.fetchone()
    merged = (
        _merge_snapshot_payload(existing[1], event) if existing is not None else None
    )
    if existing is not None and merged is not None:
        await database.execute(
            "UPDATE outbox SET payload = ? WHERE event_id = ? AND community = ?",
            (merged, existing[0], community),
        )
        return False

    sealed_previous = existing is not None
    if existing is not None:
        await database.execute(
            "UPDATE outbox SET available_at = ?, aggregate_key = NULL "
            "WHERE event_id = ? AND community = ?",
            (now, existing[0], community),
        )
    await database.execute(
        "INSERT OR IGNORE INTO outbox "
        "(event_id, community, payload, available_at, aggregate_key, delivery_key) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (
            event.event_id,
            community,
            _new_snapshot_payload(event),
            now + aggregation_seconds,
            key,
            delivery_key(event.event_id, community),
        ),
    )
    return sealed_previous


async def _enqueue_community_event(
    database: aiosqlite.Connection,
    community: str,
    event: NormalizedEvent,
    *,
    aggregation_seconds: int,
    catching_up: bool,
) -> bool:
    """Persist one routed community delivery; return True if ready immediately."""
    if event.source == "bachelier" and event.type in TELEMETRY_TYPES:
        if not await _claim_unseen_telemetry(database, event.event_id, community):
            return False
        if catching_up:
            await _upsert_catch_up_snapshot(
                database, event.competition_id, community, event
            )
            return False
        return await _upsert_live_snapshot(
            database, event.competition_id, community, event, aggregation_seconds
        )

    await database.execute(
        "INSERT OR IGNORE INTO outbox "
        "(event_id, community, payload, delivery_key) VALUES (?, ?, ?, ?)",
        (
            event.event_id,
            community,
            event.model_dump_json(),
            delivery_key(event.event_id, community),
        ),
    )
    return True


async def record_event(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    feed_id: str,
    token: str,
    event: NormalizedEvent | None,
    communities: list[str],
    aggregation_seconds: int = 60,
    catch_up: bool = False,
    *,
    wakeup: asyncio.Event | None = None,
) -> None:
    """Atomically persist routed deliveries, telemetry snapshots, and feed cursor."""
    queued = False
    async with lock:
        try:
            catching_up = False
            if catch_up:
                async with database.execute(
                    "SELECT 1 FROM catch_up_feeds WHERE feed_id = ?", (feed_id,)
                ) as cursor:
                    catching_up = await cursor.fetchone() is not None
            if event is not None:
                for community in communities:
                    queued |= await _enqueue_community_event(
                        database,
                        community,
                        event,
                        aggregation_seconds=aggregation_seconds,
                        catching_up=catching_up,
                    )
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
    """Sleep until timeout expires or either stop or wakeup is signalled."""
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


async def _claim_next_delivery(
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    state: _DeliveryState,
    wakeup: asyncio.Event | None,
) -> tuple[str, str, str, str] | None:
    """Claim the next eligible community head-of-queue delivery under lock."""
    async with lock:
        now = time.time()
        async with database.execute(_DELIVERABLE_QUERY, (now, now)) as cursor:
            rows = await cursor.fetchall()
        row = min(
            (row for row in rows if row[1] not in state.in_flight),
            key=lambda row: state.last_attempt.get(row[1], -1),
            default=None,
        )
        if row is None:
            if wakeup is not None:
                wakeup.clear()
            return None
        if row[4] is not None:
            await database.execute(
                "UPDATE outbox SET aggregate_key = NULL "
                "WHERE event_id = ? AND community = ?",
                (row[0], row[1]),
            )
            await database.commit()
        state.in_flight.add(row[1])
        state.last_attempt[row[1]] = next(state.sequence)
        return (str(row[0]), str(row[1]), str(row[2]), str(row[3]))


def _log_delivery_failure(event_id: str, community: str, exc: httpx.HTTPError) -> None:
    """Log a failed Bot delivery attempt with HTTP status when available."""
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


async def _post_delivery(
    client: httpx.AsyncClient,
    bot: BotConfig,
    delivery: tuple[str, str, str, str],
) -> None:
    """POST one outbox payload to the Bot ingest endpoint."""
    _event_id, community, payload, key = delivery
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


async def deliver(  # pylint: disable=too-many-arguments
    database: aiosqlite.Connection,
    lock: asyncio.Lock,
    bot: BotConfig,
    monitor: Monitor | None = None,
    *,
    wakeup: asyncio.Event | None = None,
    stop: asyncio.Event | None = None,
) -> None:
    """Run bounded concurrent workers delivering outbox rows in per-community order."""
    state = _DeliveryState()
    async with httpx.AsyncClient(timeout=10.0) as client:

        async def _worker() -> None:
            while stop is None or not stop.is_set():
                claimed = await _claim_next_delivery(database, lock, state, wakeup)
                if claimed is None:
                    await _wait_for(_POLL_INTERVAL_SECONDS, stop=stop, wakeup=wakeup)
                    continue
                event_id, community, _payload, key = claimed
                try:
                    try:
                        await _post_delivery(client, bot, claimed)
                    except httpx.HTTPError as exc:
                        if monitor is not None:
                            monitor.handoff_failures += 1
                        _log_delivery_failure(event_id, community, exc)
                        delay = min(
                            state.retries.get(key, 0.5) * 2, _MAX_RETRY_DELAY_SECONDS
                        )
                        state.retries[key] = delay
                        async with lock:
                            await database.execute(
                                "UPDATE outbox SET available_at = ? "
                                "WHERE event_id = ? AND community = ?",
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
                    state.retries.pop(key, None)
                finally:
                    async with lock:
                        state.in_flight.remove(community)

        async with asyncio.TaskGroup() as group:
            for _ in range(_DELIVERY_WORKERS):
                group.create_task(_worker())
