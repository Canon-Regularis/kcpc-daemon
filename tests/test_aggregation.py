"""Tests for Bachelier telemetry snapshot aggregation and deduplication."""

import asyncio
import json
from pathlib import Path

import aiosqlite
import pytest

from kcpc_daemon import outbox
from kcpc_daemon.config import Config, FeedConfig, RouteConfig
from kcpc_daemon.events import FeedEvent, normalize
from kcpc_daemon.outbox import initialize, record_event


async def test_bachelier_aggregation_survives_reopen(tmp_path: Path) -> None:
    """Pending telemetry snapshots and cursors persist across database reopens."""
    path = tmp_path / "db"
    lock = asyncio.Lock()
    async with aiosqlite.connect(path) as db:
        await initialize(db)
        for token, price in [("1", 10), ("2", 11)]:
            event = normalize(
                "trading",
                FeedEvent(type="prices", id="ABC", data={"price": price}, token=token),
                "bachelier",
            )
            assert event is not None
            await record_event(db, lock, "trading", token, event, ["club"], 60)
    async with aiosqlite.connect(path) as db:
        await initialize(db)
        async with db.execute("SELECT payload, available_at FROM outbox") as cursor:
            rows = list(await cursor.fetchall())
        assert len(rows) == 1
        payload = json.loads(rows[0][0])
        assert payload["source"] == "bachelier"
        assert payload["data"] == {"count": 2, "items": {"ABC": {"price": 11}}}
        assert rows[0][1] > 0
        async with db.execute(
            "SELECT token FROM feed_cursors WHERE feed_id = 'trading'"
        ) as cursor:
            assert await cursor.fetchone() == ("2",)


async def test_replayed_telemetry_is_not_aggregated_after_delivery(
    tmp_path: Path,
) -> None:
    """Replayed telemetry event IDs are ignored both before and after delivery."""
    path = tmp_path / "db"
    lock = asyncio.Lock()
    first = normalize(
        "trading",
        FeedEvent(type="prices", id="ABC", data={"price": 10}, token="1"),
        "bachelier",
    )
    second = normalize(
        "trading",
        FeedEvent(type="prices", id="ABC", data={"price": 11}, token="2"),
        "bachelier",
    )
    assert first is not None and second is not None
    async with aiosqlite.connect(path) as db:
        await initialize(db)
        await record_event(db, lock, "trading", "1", first, ["club", "other"])
        await record_event(db, lock, "trading", "1", first, ["club", "other"])
        async with db.execute(
            "SELECT payload FROM outbox ORDER BY community"
        ) as cursor:
            rows = list(await cursor.fetchall())
        assert len(rows) == 2
        assert all(json.loads(row[0])["data"]["count"] == 1 for row in rows)
        await db.execute("DELETE FROM outbox")
        await db.commit()
    async with aiosqlite.connect(path) as db:
        await initialize(db)
        await record_event(db, lock, "trading", "1", first, ["club", "other"])
        await record_event(db, lock, "trading", "2", second, ["club", "other"])
        async with db.execute("SELECT event_id, payload FROM outbox") as cursor:
            rows = list(await cursor.fetchall())
        assert len(rows) == 2
        for event_id, payload in rows:
            assert event_id == second.event_id
            assert json.loads(payload)["data"] == {
                "count": 1,
                "items": {"ABC": {"price": 11}},
            }


def test_bachelier_event_types() -> None:
    """Bachelier event types normalize only when source is bachelier."""
    for kind in ("prices", "trades", "market_events", "leaderboard"):
        event = FeedEvent(type=kind, id="1", data={}, token="1")
        assert normalize("trading", event, "bachelier") is not None
        assert normalize("contest", event) is None


async def test_snapshot_splits_when_item_limit_reached(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Snapshots seal and split once MAX_SNAPSHOT_ITEMS distinct objects are reached."""
    monkeypatch.setattr(outbox, "MAX_SNAPSHOT_ITEMS", 2)
    Config(
        feeds=[
            FeedConfig(id="trading", url="https://example.com/feed", source="bachelier")
        ],
        routes=[
            RouteConfig(
                competition_id="trading", community="club", event_types=["trades"]
            )
        ],
    )
    with pytest.raises(ValueError, match="unsupported event_types"):
        Config(
            feeds=[
                FeedConfig(
                    id="trading", url="https://example.com/feed", source="bachelier"
                )
            ],
            routes=[
                RouteConfig(
                    competition_id="trading",
                    community="club",
                    event_types=["submissions"],
                )
            ],
        )
    async with aiosqlite.connect(tmp_path / "db") as db:
        await initialize(db)
        lock = asyncio.Lock()
        for idx in range(3):
            event = normalize(
                "trading",
                FeedEvent(
                    type="trades", id=f"t{idx}", data={"qty": idx}, token=str(idx)
                ),
                "bachelier",
            )
            assert event is not None
            await record_event(db, lock, "trading", str(idx), event, ["club"], 60)
        async with db.execute(
            "SELECT payload, aggregate_key FROM outbox ORDER BY rowid"
        ) as cursor:
            rows = list(await cursor.fetchall())
        assert len(rows) == 2
        assert rows[0][1] is None
        assert json.loads(rows[0][0])["data"]["count"] == 2
        assert rows[1][1] is not None
        assert json.loads(rows[1][0])["data"]["count"] == 1


async def test_telemetry_seen_is_scoped_per_community(tmp_path: Path) -> None:
    """Adding a new community still allows it to receive replayed telemetry."""
    event = normalize(
        "trading",
        FeedEvent(type="prices", id="ABC", data={"price": 10}, token="1"),
        "bachelier",
    )
    assert event is not None
    async with aiosqlite.connect(tmp_path / "db") as db:
        await initialize(db)
        lock = asyncio.Lock()
        await record_event(db, lock, "trading", "1", event, ["alpha"])
        await record_event(db, lock, "trading", "1", event, ["alpha", "beta"])
        async with db.execute(
            "SELECT community, payload FROM outbox ORDER BY community"
        ) as cursor:
            rows = list(await cursor.fetchall())
        assert [community for community, _ in rows] == ["alpha", "beta"]
        assert all(json.loads(payload)["data"]["count"] == 1 for _, payload in rows)
