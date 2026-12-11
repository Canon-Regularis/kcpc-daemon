"""Synthetic contest traffic through the full daemon pipeline."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from aiohttp import web

from kcpc_daemon.config import BotConfig, Config, FeedConfig, RouteConfig
from kcpc_daemon.main import serve


async def test_synthetic_feed_delivers_without_loss_or_visible_duplicates(
    tmp_path: Path,
    free_port: Callable[[], int],
    start_server: Callable[[web.Application], Awaitable[int]],
    wait_outbox_empty: Callable[..., Awaitable[None]],
) -> None:
    """500 synthetic submissions deliver once each despite a lost acknowledgement."""
    total = 500
    deliveries: dict[str, dict[str, Any]] = {}
    attempts: dict[str, int] = {}
    complete = asyncio.Event()
    retry_succeeded = asyncio.Event()
    mismatches: list[str] = []

    async def feed(request: web.Request) -> web.Response:
        start = int(request.query.get("since_token", "0"))
        events = (
            json.dumps(
                {
                    "type": "submissions",
                    "id": str(i),
                    "data": {"number": i},
                    "token": str(i),
                }
            )
            + "\n"
            for i in range(start + 1, total + 1)
        )
        return web.Response(text="".join(events))

    async def bot(request: web.Request) -> web.Response:
        key = request.headers["Idempotency-Key"]
        event = await request.json()
        attempts[key] = attempts.get(key, 0) + 1
        if key in deliveries:
            if deliveries[key] != event:
                mismatches.append(key)
        else:
            deliveries[key] = event
        if len(deliveries) == total:
            complete.set()
        # Simulate accepting an event but losing its acknowledgement once.
        if event["object_id"] == "1" and attempts[key] == 1:
            return web.Response(status=503)
        if event["object_id"] == "1" and attempts[key] == 2:
            retry_succeeded.set()
        return web.Response(status=204)

    app = web.Application()
    app.router.add_get("/feed", feed)
    app.router.add_post("/bot", bot)
    port = await start_server(app)
    config = Config(
        port=free_port(),
        database_path=tmp_path / "db",
        feeds=[FeedConfig(id="contest", url=f"http://127.0.0.1:{port}/feed")],
        routes=[RouteConfig(competition_id="contest", community="club")],
        bot=BotConfig(url=f"http://127.0.0.1:{port}/bot", token="secret"),
    )
    stop = asyncio.Event()
    task = asyncio.create_task(serve(config, stop))
    try:
        await asyncio.wait_for(complete.wait(), 120)
        await asyncio.wait_for(retry_succeeded.wait(), 10)
        await wait_outbox_empty(config.database_path, timeout=10.0)
        assert {int(event["object_id"]) for event in deliveries.values()} == set(
            range(1, total + 1)
        )
        assert len(deliveries) == total
        for event in deliveries.values():
            assert event["type"] == "submissions"
            assert event["data"] == {"number": int(event["object_id"])}
        assert not mismatches
        assert sum(attempts.values()) == total + 1
    finally:
        stop.set()
        await asyncio.wait_for(task, 5)
