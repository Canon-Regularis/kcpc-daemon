"""Shared pytest fixtures and helpers for daemon tests."""

import asyncio
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path

import aiosqlite
import pytest
from aiohttp import web


def _allocate_free_port() -> int:
    """Bind an ephemeral localhost socket and return its port number."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture(name="free_port")
def _free_port_fixture() -> Callable[[], int]:
    """Return a factory that allocates an unused local TCP port."""
    return _allocate_free_port


@pytest.fixture(name="start_server")
async def _start_server_fixture() -> AsyncIterator[
    Callable[[web.Application], Awaitable[int]]
]:
    """Start ephemeral aiohttp test servers and clean them up automatically."""
    runners: list[web.AppRunner] = []

    async def _start(app: web.Application) -> int:
        runner = web.AppRunner(app)
        await runner.setup()
        runners.append(runner)
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        assert site._server is not None  # pylint: disable=protected-access
        return int(site._server.sockets[0].getsockname()[1])  # type: ignore[attr-defined]  # pylint: disable=protected-access

    try:
        yield _start
    finally:
        for runner in reversed(runners):
            await runner.cleanup()


@pytest.fixture(name="wait_outbox_empty")
def _wait_outbox_empty_fixture() -> Callable[..., Awaitable[None]]:
    """Return an async helper that polls until the outbox table has zero rows."""

    async def _wait(
        source: aiosqlite.Connection | Path,
        *,
        lock: asyncio.Lock | None = None,
        timeout: float = 5.0,
    ) -> None:
        async with asyncio.timeout(timeout):
            while True:
                if isinstance(source, Path):
                    async with (
                        aiosqlite.connect(source) as db,
                        db.execute("SELECT count(*) FROM outbox") as cursor,
                    ):
                        row = await cursor.fetchone()
                elif lock is not None:
                    async with (
                        lock,
                        source.execute("SELECT count(*) FROM outbox") as cursor,
                    ):
                        row = await cursor.fetchone()
                else:
                    async with source.execute("SELECT count(*) FROM outbox") as cursor:
                        row = await cursor.fetchone()
                if row == (0,):
                    return
                await asyncio.sleep(0.01)

    return _wait
