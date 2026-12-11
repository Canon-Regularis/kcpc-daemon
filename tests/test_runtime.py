"""Tests for runtime CLI validation, HTTP endpoints, metrics, and shutdown."""

import asyncio
import os
import signal
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web
from pydantic import ValidationError

from kcpc_daemon.config import Config, FeedConfig, load_config
from kcpc_daemon.main import main, serve
from kcpc_daemon.monitor import Monitor


def test_config_validation(tmp_path: Path) -> None:
    """YAML config loader validates defaults, ranges, unknown keys, and mapping type."""
    path = tmp_path / "config.yaml"
    path.write_text("port: 1234\nlog_level: DEBUG\n")
    assert load_config(path).port == 1234
    path.write_text("port: 99999\n")
    with pytest.raises(ValidationError):
        load_config(path)
    path.write_text("unknown: true\n")
    with pytest.raises(ValidationError):
        load_config(path)
    path.write_text("[]\n")
    with pytest.raises(TypeError, match="mapping"):
        load_config(path)


@pytest.mark.parametrize(
    ("token", "extra", "expected"),
    [
        ("invalid token secret", "", "token must be a nonempty bearer token"),
        (
            "valid-secret",
            "routes:\n  - competition_id: missing\n    community: test\n",
            "route competition_id must match a feed id",
        ),
    ],
)
def test_cli_validation_hides_token(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    token: str,
    extra: str,
    expected: str,
) -> None:
    """CLI validation errors omit raw config input so secrets never appear in stderr."""
    path = tmp_path / "config.yaml"
    path.write_text(f"bot:\n  url: https://example.com\n  token: '{token}'\n{extra}")
    monkeypatch.setattr(sys, "argv", ["kcpc-daemon", "--config", str(path)])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    stderr = capsys.readouterr().err
    assert expected in stderr
    assert token not in stderr


def test_cli_yaml_error_hides_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Malformed YAML errors suppress source snippets that could leak secrets."""
    path = tmp_path / "config.yaml"
    path.write_text("bot:\n  token: secret: value\n")
    monkeypatch.setattr(sys, "argv", ["kcpc-daemon", "--config", str(path)])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    stderr = capsys.readouterr().err
    assert "malformed YAML" in stderr
    assert "secret" not in stderr


async def test_health_and_shutdown(
    tmp_path: Path, free_port: Callable[[], int]
) -> None:
    """Daemon serves /health, /ready, and /metrics and stops cleanly on stop event."""
    port = free_port()
    config = Config(port=port, database_path=tmp_path / "data" / "db.sqlite")
    stop = asyncio.Event()
    task = asyncio.create_task(serve(config, stop))
    try:
        async with aiohttp.ClientSession() as session:
            for _ in range(100):
                if task.done():
                    await task
                try:
                    async with session.get(
                        f"http://127.0.0.1:{port}/health"
                    ) as response:
                        assert response.status == 200
                        assert await response.json() == {"status": "ok"}
                        break
                except aiohttp.ClientConnectorError:
                    await asyncio.sleep(0.01)
            else:
                pytest.fail("health server did not start")
        assert config.database_path.exists()
        async with aiohttp.ClientSession() as session:
            async with session.get(f"http://127.0.0.1:{port}/ready") as response:
                assert response.status == 200
            async with session.get(f"http://127.0.0.1:{port}/metrics") as response:
                metrics = await response.text()
                assert "kcpc_outbox_depth 0" in metrics
                assert "kcpc_handoff_failures_total 0" in metrics
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=2)
    async with aiohttp.ClientSession() as session:
        with pytest.raises(aiohttp.ClientConnectorError):
            await session.get(f"http://127.0.0.1:{port}/health")


async def test_unavailable_feed_is_not_ready(
    tmp_path: Path, free_port: Callable[[], int]
) -> None:
    """Readiness returns 503 and connected gauge is 0 when a feed is unreachable."""
    port = free_port()
    feed_port = free_port()
    config = Config(
        port=port,
        database_path=tmp_path / "db",
        feeds=[FeedConfig(id="contest", url=f"http://127.0.0.1:{feed_port}/feed")],
    )
    stop = asyncio.Event()
    task = asyncio.create_task(serve(config, stop))
    try:
        async with aiohttp.ClientSession() as session:
            async with asyncio.timeout(5):
                while True:
                    try:
                        async with session.get(
                            f"http://127.0.0.1:{port}/ready"
                        ) as response:
                            assert response.status == 503
                            break
                    except aiohttp.ClientConnectorError:
                        await asyncio.sleep(0.01)
            async with session.get(f"http://127.0.0.1:{port}/metrics") as response:
                assert (
                    'kcpc_feed_connected{feed_id="contest"} 0' in await response.text()
                )
    finally:
        stop.set()
        await asyncio.wait_for(task, 5)


async def test_database_failure_prevents_start(tmp_path: Path) -> None:
    """Startup fails with OSError when the database parent path is invalid."""
    blocker = tmp_path / "file"
    blocker.write_text("not a directory")
    with pytest.raises(OSError):
        await serve(Config(database_path=blocker / "db"), asyncio.Event())


async def test_sigterm_stops_process(
    tmp_path: Path, free_port: Callable[[], int]
) -> None:
    """Sending SIGTERM terminates the daemon cleanly with exit code 0."""
    port = free_port()
    config = tmp_path / "config.yaml"
    config.write_text(f"port: {port}\ndatabase_path: {tmp_path / 'db.sqlite'}\n")
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "kcpc_daemon.main",
        "--config",
        str(config),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with aiohttp.ClientSession() as session:
            for _ in range(200):
                if process.returncode is not None:
                    assert process.stderr is not None
                    err = (await process.stderr.read()).decode(errors="replace")
                    pytest.fail(f"daemon exited early: {err}")
                try:
                    async with session.get(f"http://127.0.0.1:{port}/health"):
                        break
                except aiohttp.ClientConnectorError:
                    await asyncio.sleep(0.01)
            else:
                pytest.fail("daemon did not start")
        os.kill(process.pid, signal.SIGTERM)
        await asyncio.wait_for(process.communicate(), timeout=5)
        assert process.returncode == 0
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def test_silent_connected_feed_is_not_ready(
    tmp_path: Path,
    free_port: Callable[[], int],
    start_server: Callable[[web.Application], Awaitable[int]],
) -> None:
    """A connected feed that has not sent any bytes reports connected=1 but ready=503."""
    connected = asyncio.Event()
    release = asyncio.Event()

    async def silent(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse()
        await response.prepare(request)
        connected.set()
        await release.wait()
        return response

    app = web.Application()
    app.router.add_get("/feed", silent)
    feed_port = await start_server(app)
    port = free_port()
    config = Config(
        port=port,
        database_path=tmp_path / "db",
        feeds=[FeedConfig(id="contest", url=f"http://127.0.0.1:{feed_port}/feed")],
    )
    stop = asyncio.Event()
    task = asyncio.create_task(serve(config, stop))
    try:
        await asyncio.wait_for(connected.wait(), 5)
        async with aiohttp.ClientSession() as session:
            async with session.get(f"http://127.0.0.1:{port}/ready") as response:
                assert response.status == 503
            async with asyncio.timeout(5):
                while True:
                    async with session.get(
                        f"http://127.0.0.1:{port}/metrics"
                    ) as response:
                        if (
                            'kcpc_feed_connected{feed_id="contest"} 1'
                            in await response.text()
                        ):
                            break
                    await asyncio.sleep(0.01)
    finally:
        release.set()
        stop.set()
        await asyncio.wait_for(task, 5)


def test_monitor_keeps_activity_when_connection_changes() -> None:
    """Monitor preserves last activity timestamp across reconnects while clearing active."""
    monitor = Monitor({"contest": 60})
    monitor.connected.add("contest")
    monitor.touch("contest")
    last_activity = monitor.activity["contest"]
    assert monitor.alive("contest")
    monitor.connected.discard("contest")
    monitor.active.discard("contest")
    monitor.connected.add("contest")
    assert not monitor.alive("contest")
    assert monitor.activity["contest"] == last_activity


async def test_metrics_groups_families_and_ignores_corrupt_feed_activity(
    tmp_path: Path,
    free_port: Callable[[], int],
    start_server: Callable[[web.Application], Awaitable[int]],
) -> None:
    """Prometheus output groups metric families contiguously and ignores corrupt lines."""
    release = asyncio.Event()
    bad_hits = asyncio.Event()

    async def healthy(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse()
        await response.prepare(request)
        await response.write(b"\n")
        await release.wait()
        return response

    async def corrupt(_request: web.Request) -> web.Response:
        bad_hits.set()
        return web.Response(text="not-json\n")

    app = web.Application()
    app.router.add_get("/ok1", healthy)
    app.router.add_get("/ok2", healthy)
    app.router.add_get("/bad", corrupt)
    feed_port = await start_server(app)
    port = free_port()
    config = Config(
        port=port,
        database_path=tmp_path / "db",
        feeds=[
            FeedConfig(id="f1", url=f"http://127.0.0.1:{feed_port}/ok1"),
            FeedConfig(id="f2", url=f"http://127.0.0.1:{feed_port}/ok2"),
            FeedConfig(id="bad", url=f"http://127.0.0.1:{feed_port}/bad"),
        ],
    )
    stop = asyncio.Event()
    task = asyncio.create_task(serve(config, stop))
    try:
        await asyncio.wait_for(bad_hits.wait(), 5)
        async with aiohttp.ClientSession() as session:
            async with asyncio.timeout(5):
                while True:
                    async with session.get(
                        f"http://127.0.0.1:{port}/metrics"
                    ) as response:
                        text = await response.text()
                    if (
                        'kcpc_feed_idle_seconds{feed_id="f1"}' in text
                        and 'kcpc_feed_idle_seconds{feed_id="f2"}' in text
                    ):
                        break
                    await asyncio.sleep(0.02)
            assert 'kcpc_feed_idle_seconds{feed_id="bad"}' not in text
            connected_idxs = [
                i
                for i, line in enumerate(text.splitlines())
                if line.startswith("kcpc_feed_connected{")
            ]
            idle_idxs = [
                i
                for i, line in enumerate(text.splitlines())
                if line.startswith("kcpc_feed_idle_seconds{")
            ]
            assert len(connected_idxs) == 3
            assert len(idle_idxs) == 2
            assert max(connected_idxs) < min(idle_idxs)
            assert "# TYPE kcpc_feed_connected gauge" in text
            assert "# TYPE kcpc_handoff_failures_total counter" in text
    finally:
        release.set()
        stop.set()
        await asyncio.wait_for(task, 5)
