import asyncio
from pathlib import Path

import aiosqlite
import pytest
from aiohttp import web

from kcpc_daemon.config import BotConfig, RouteConfig
from kcpc_daemon.events import FeedEvent, normalize
from kcpc_daemon.monitor import Monitor
from kcpc_daemon.outbox import deliver, delivery_key, initialize, record_event


@pytest.mark.parametrize("community", ["club café", "club\nother", " club", "club "])
def test_invalid_community_key_rejected(community: str) -> None:
    with pytest.raises(ValueError, match="printable ASCII"):
        RouteConfig(competition_id="contest", community=community)


@pytest.mark.parametrize("token", ["", "sécret", "secret\nother", "has space"])
def test_invalid_bot_token_rejected(token: str) -> None:
    with pytest.raises(ValueError, match="bearer token"):
        BotConfig(url="https://example.com/ingest", token=token)


async def test_atomic_record_and_retry_delivery(tmp_path: Path) -> None:
    attempts: list[tuple[str | None, str | None, str | None, dict]] = []
    delivered = asyncio.Event()

    async def bot(request: web.Request) -> web.Response:
        attempts.append(
            (
                request.headers.get("Authorization"),
                request.headers.get("Idempotency-Key"),
                request.headers.get("X-Community-Key"),
                await request.json(),
            )
        )
        if len(attempts) == 1:
            return web.Response(status=503)
        delivered.set()
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/ingest", bot)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None
    port = site._server.sockets[0].getsockname()[1]
    try:
        async with aiosqlite.connect(tmp_path / "db") as db:
            await initialize(db)
            lock = asyncio.Lock()
            event = normalize(
                "contest", FeedEvent(type="teams", id="a", data={}, token="1")
            )
            assert event is not None
            community = RouteConfig(competition_id="contest", community="coding club")
            await record_event(db, lock, "contest", "1", event, [community.community])
            await record_event(db, lock, "contest", "1", event, [community.community])
            async with db.execute("SELECT count(*) FROM outbox") as cursor:
                assert await cursor.fetchone() == (1,)
            monitor = Monitor({})
            task = asyncio.create_task(
                deliver(
                    db,
                    lock,
                    BotConfig(url=f"http://127.0.0.1:{port}/ingest", token="secret"),
                    monitor,
                )
            )
            try:
                await asyncio.wait_for(delivered.wait(), 4)
                for _ in range(100):
                    async with (
                        lock,
                        db.execute("SELECT count(*) FROM outbox") as cursor,
                    ):
                        row = await cursor.fetchone()
                    if row == (0,):
                        break
                    await asyncio.sleep(0.01)
                assert row == (0,)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            assert len(attempts) == 2
            assert monitor.handoff_failures == 1
            assert attempts[0] == attempts[1]
            assert attempts[0][:3] == (
                "Bearer secret",
                delivery_key(event.event_id, community.community),
                community.community,
            )
            assert attempts[0][3]["event_id"] == event.event_id
            async with db.execute(
                "SELECT token FROM feed_cursors WHERE feed_id='contest'"
            ) as cursor:
                assert await cursor.fetchone() == ("1",)
    finally:
        await runner.cleanup()


async def test_record_rolls_back_cursor_when_outbox_fails(tmp_path: Path) -> None:
    async with aiosqlite.connect(tmp_path / "db") as db:
        await initialize(db)
        await db.execute("DROP TABLE outbox")
        await db.commit()
        event = normalize(
            "contest", FeedEvent(type="teams", id="a", data={}, token="1")
        )
        with pytest.raises(aiosqlite.OperationalError):
            await record_event(db, asyncio.Lock(), "contest", "1", event, ["club"])
        async with db.execute("SELECT * FROM feed_cursors") as cursor:
            assert await cursor.fetchall() == []


async def test_fanout_and_legacy_outbox_migration(tmp_path: Path) -> None:
    async with aiosqlite.connect(tmp_path / "db") as db:
        await db.execute(
            "CREATE TABLE outbox (event_id TEXT PRIMARY KEY, community TEXT NOT NULL, payload TEXT NOT NULL, available_at REAL NOT NULL DEFAULT 0, aggregate_key TEXT)"
        )
        await db.execute(
            "INSERT INTO outbox (event_id, community, payload) VALUES ('old', 'club', '{}')"
        )
        await db.commit()
        await initialize(db)
        event = normalize(
            "contest", FeedEvent(type="teams", id="a", data={}, token="1")
        )
        assert event is not None
        await record_event(db, asyncio.Lock(), "contest", "1", event, ["club", "other"])
        async with db.execute(
            "SELECT event_id, community, delivery_key FROM outbox ORDER BY rowid"
        ) as cursor:
            rows = await cursor.fetchall()
        assert rows == [
            ("old", "club", "old"),
            (event.event_id, "club", delivery_key(event.event_id, "club")),
            (event.event_id, "other", delivery_key(event.event_id, "other")),
        ]
        assert rows[1][2] != rows[2][2]


async def test_failed_community_does_not_block_others(tmp_path: Path) -> None:
    received: list[str] = []
    failed = asyncio.Event()
    succeeded = asyncio.Event()

    async def bot(request: web.Request) -> web.Response:
        community = request.headers["X-Community-Key"]
        received.append(community)
        if community == "bad":
            failed.set()
            return web.Response(status=503)
        succeeded.set()
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/", bot)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None
    port = site._server.sockets[0].getsockname()[1]
    try:
        async with aiosqlite.connect(tmp_path / "db") as db:
            await initialize(db)
            lock = asyncio.Lock()
            event = normalize(
                "contest", FeedEvent(type="teams", id="a", data={}, token="1")
            )
            assert event is not None
            await record_event(db, lock, "contest", "1", event, ["bad", "good"])
            task = asyncio.create_task(
                deliver(
                    db, lock, BotConfig(url=f"http://127.0.0.1:{port}/", token="secret")
                )
            )
            try:
                await asyncio.wait_for(
                    asyncio.gather(failed.wait(), succeeded.wait()), 0.8
                )
                assert set(received[:2]) == {"bad", "good"}
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    finally:
        await runner.cleanup()


async def test_slow_retry_preserves_order_without_blocking_other_community(
    tmp_path: Path,
) -> None:
    received: list[tuple[str, str]] = []
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    healthy_delivered = asyncio.Event()
    finished = asyncio.Event()

    async def bot(request: web.Request) -> web.Response:
        community = request.headers["X-Community-Key"]
        event_id = (await request.json())["event_id"]
        received.append((community, event_id))
        if community == "slow" and sum(c == "slow" for c, _ in received) == 1:
            first_started.set()
            await release_first.wait()
            return web.Response(status=503)
        if community == "healthy":
            healthy_delivered.set()
        if community == "slow" and sum(c == "slow" for c, _ in received) == 3:
            finished.set()
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/", bot)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None
    port = site._server.sockets[0].getsockname()[1]
    try:
        async with aiosqlite.connect(tmp_path / "db") as db:
            await initialize(db)
            lock = asyncio.Lock()
            first = normalize(
                "contest", FeedEvent(type="teams", id="a", data={}, token="1")
            )
            second = normalize(
                "contest", FeedEvent(type="teams", id="b", data={}, token="2")
            )
            assert first is not None and second is not None
            await record_event(db, lock, "contest", "1", first, ["slow"])
            await record_event(db, lock, "contest", "2", second, ["slow", "healthy"])
            task = asyncio.create_task(
                deliver(
                    db, lock, BotConfig(url=f"http://127.0.0.1:{port}/", token="secret")
                )
            )
            try:
                await asyncio.wait_for(first_started.wait(), 2)
                await asyncio.wait_for(healthy_delivered.wait(), 2)
                assert [
                    event for community, event in received if community == "slow"
                ] == [first.event_id]
                release_first.set()
                await asyncio.wait_for(finished.wait(), 5)
                assert [
                    event for community, event in received if community == "slow"
                ] == [first.event_id, first.event_id, second.event_id]
            finally:
                release_first.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    finally:
        await runner.cleanup()


async def test_waiting_community_runs_before_slow_retries(tmp_path: Path) -> None:
    started = {f"slow{i}": asyncio.Event() for i in range(5)}
    release = {name: asyncio.Event() for name in started}
    healthy = asyncio.Event()
    received: list[str] = []

    async def bot(request: web.Request) -> web.Response:
        community = request.headers["X-Community-Key"]
        received.append(community)
        if community == "healthy":
            healthy.set()
            return web.Response(status=204)
        started[community].set()
        await release[community].wait()
        return web.Response(status=503)

    app = web.Application()
    app.router.add_post("/", bot)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None
    port = site._server.sockets[0].getsockname()[1]
    try:
        async with aiosqlite.connect(tmp_path / "db") as db:
            await initialize(db)
            lock = asyncio.Lock()
            event = normalize(
                "contest", FeedEvent(type="teams", id="a", data={}, token="1")
            )
            assert event is not None
            await record_event(db, lock, "contest", "1", event, [*started, "healthy"])
            task = asyncio.create_task(
                deliver(
                    db, lock, BotConfig(url=f"http://127.0.0.1:{port}/", token="secret")
                )
            )
            try:
                await asyncio.wait_for(
                    asyncio.gather(*(started[f"slow{i}"].wait() for i in range(4))), 2
                )
                release["slow0"].set()
                await asyncio.wait_for(started["slow4"].wait(), 2)
                await asyncio.sleep(1.1)
                release["slow1"].set()
                await asyncio.wait_for(healthy.wait(), 2)
                assert received.count("slow0") == 1
            finally:
                for gate in release.values():
                    gate.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    finally:
        await runner.cleanup()


async def test_wal_mode_wakeup_and_graceful_drain(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    attempts = 0

    async def bot(_request: web.Request) -> web.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return web.Response(status=503)
        started.set()
        await release.wait()
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/ingest", bot)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None
    port = site._server.sockets[0].getsockname()[1]
    try:
        async with aiosqlite.connect(tmp_path / "db") as db:
            await initialize(db)
            async with db.execute("PRAGMA journal_mode") as cursor:
                mode = await cursor.fetchone()
            assert mode is not None and mode[0].lower() == "wal"
            lock = asyncio.Lock()
            wakeup = asyncio.Event()
            stop = asyncio.Event()
            with caplog.at_level("WARNING"):
                task = asyncio.create_task(
                    deliver(
                        db,
                        lock,
                        BotConfig(url=f"http://127.0.0.1:{port}/ingest", token="sec"),
                        wakeup=wakeup,
                        stop=stop,
                    )
                )
                await asyncio.sleep(0.05)
                event = normalize(
                    "contest", FeedEvent(type="teams", id="a", data={}, token="1")
                )
                assert event is not None
                await record_event(
                    db, lock, "contest", "1", event, ["club"], wakeup=wakeup
                )
                await asyncio.wait_for(started.wait(), 3)
                stop.set()
                release.set()
                await asyncio.wait_for(task, 3)
            async with db.execute("SELECT count(*) FROM outbox") as cursor:
                assert await cursor.fetchone() == (0,)
        assert "status=503" in caplog.text
    finally:
        release.set()
        await runner.cleanup()


async def test_pending_snapshot_does_not_block_immediate_events_for_same_community(
    tmp_path: Path,
) -> None:
    delivered: list[str] = []
    done = asyncio.Event()

    async def bot(request: web.Request) -> web.Response:
        body = await request.json()
        delivered.append(body["type"])
        if len(delivered) == 2:
            done.set()
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/", bot)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None
    port = site._server.sockets[0].getsockname()[1]
    try:
        async with aiosqlite.connect(tmp_path / "db") as db:
            await initialize(db)
            lock = asyncio.Lock()
            wakeup = asyncio.Event()
            price = normalize(
                "trading",
                FeedEvent(type="prices", id="ABC", data={"p": 1}, token="1"),
                "bachelier",
            )
            market = normalize(
                "trading",
                FeedEvent(type="market_events", id="open", data={}, token="2"),
                "bachelier",
            )
            submission = normalize(
                "contest",
                FeedEvent(type="submissions", id="s1", data={}, token="1"),
            )
            assert price is not None and market is not None and submission is not None
            await record_event(
                db, lock, "trading", "1", price, ["alpha"], 60, wakeup=wakeup
            )
            await record_event(
                db, lock, "trading", "2", market, ["alpha"], 60, wakeup=wakeup
            )
            await record_event(
                db, lock, "contest", "1", submission, ["alpha"], 60, wakeup=wakeup
            )
            # Confirm delivery query uses idx_outbox_community
            async with db.execute(
                "EXPLAIN QUERY PLAN "
                "SELECT o.event_id, o.community, o.payload, o.delivery_key, o.aggregate_key "
                "FROM outbox AS o WHERE o.available_at <= ? AND NOT EXISTS "
                "(SELECT 1 FROM outbox AS earlier WHERE earlier.community = o.community "
                "AND earlier.rowid < o.rowid "
                "AND (earlier.aggregate_key IS NULL OR earlier.available_at <= ?)) "
                "ORDER BY o.rowid",
                (0.0, 0.0),
            ) as cursor:
                plan = " ".join(str(row) for row in await cursor.fetchall())
            assert "idx_outbox_community" in plan
            task = asyncio.create_task(
                deliver(
                    db,
                    lock,
                    BotConfig(url=f"http://127.0.0.1:{port}/", token="secret"),
                    wakeup=wakeup,
                )
            )
            try:
                await asyncio.wait_for(done.wait(), 2)
                assert delivered == ["market_events", "submissions"]
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    finally:
        await runner.cleanup()
