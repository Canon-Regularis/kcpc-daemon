"""Daemon lifecycle and health endpoint."""

import argparse
import asyncio
import logging
import signal
import time
from pathlib import Path

import aiosqlite
import yaml
from aiohttp import web
from pydantic import ValidationError

from kcpc_daemon.config import Config, load_config
from kcpc_daemon.feed import run_feed
from kcpc_daemon.monitor import Monitor
from kcpc_daemon.outbox import deliver, initialize

logger = logging.getLogger(__name__)


def _prom_label(value: str) -> str:
    return (
        value.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


async def health(_request: web.Request) -> web.Response:
    return web.json_response({"status": "ok"})


async def serve(config: Config, stop: asyncio.Event) -> None:
    config.database_path.parent.mkdir(parents=True, exist_ok=True)
    async with aiosqlite.connect(config.database_path) as database:
        await initialize(database)
        catch_up_enabled = {feed.id for feed in config.feeds if feed.catch_up}
        async with database.execute(
            "SELECT DISTINCT feed_id FROM catch_up_feeds "
            "UNION SELECT DISTINCT feed_id FROM catch_up_snapshots"
        ) as cursor:
            pending_catch_up = {row[0] for row in await cursor.fetchall()}
        for stranded_feed in sorted(pending_catch_up - catch_up_enabled):
            logger.warning(
                "Pending catch-up state exists for feed_id=%s without catch_up=true; summaries remain unreleased",
                stranded_feed,
            )
        lock = asyncio.Lock()
        monitor = Monitor({feed.id: feed.read_timeout_seconds for feed in config.feeds})
        wakeup = asyncio.Event()
        app = web.Application()
        app.router.add_get("/health", health)

        async def ready(_request: web.Request) -> web.Response:
            ready_now = all(monitor.alive(feed.id) for feed in config.feeds)
            return web.json_response(
                {"status": "ready" if ready_now else "not ready"},
                status=200 if ready_now else 503,
            )

        async def metrics(_request: web.Request) -> web.Response:
            async with lock:
                async with database.execute("SELECT count(*) FROM outbox") as cursor:
                    row = await cursor.fetchone()
                async with database.execute(
                    "SELECT count(*) FROM catch_up_snapshots"
                ) as cursor:
                    catch_up_row = await cursor.fetchone()
                async with database.execute(
                    "SELECT feed_id FROM catch_up_feeds"
                ) as cursor:
                    catching_up_feeds = {item[0] for item in await cursor.fetchall()}
            assert row is not None and catch_up_row is not None
            lines = [
                "# HELP kcpc_outbox_depth Number of queued deliveries in the outbox.",
                "# TYPE kcpc_outbox_depth gauge",
                f"kcpc_outbox_depth {row[0]}",
                "# HELP kcpc_catch_up_snapshots_depth Number of unreleased catch-up telemetry summaries.",
                "# TYPE kcpc_catch_up_snapshots_depth gauge",
                f"kcpc_catch_up_snapshots_depth {catch_up_row[0]}",
                "# HELP kcpc_handoff_failures_total Total failed Bot delivery attempts since process start.",
                "# TYPE kcpc_handoff_failures_total counter",
                f"kcpc_handoff_failures_total {monitor.handoff_failures}",
            ]
            if config.feeds:
                lines.extend(
                    [
                        "# HELP kcpc_feed_connected Whether a feed stream is currently connected.",
                        "# TYPE kcpc_feed_connected gauge",
                    ]
                )
                for feed in config.feeds:
                    label = _prom_label(feed.id)
                    lines.append(
                        f'kcpc_feed_connected{{feed_id="{label}"}} {int(feed.id in monitor.connected)}'
                    )
                lines.extend(
                    [
                        "# HELP kcpc_feed_catching_up Whether a feed is currently accumulating a downtime catch-up replay.",
                        "# TYPE kcpc_feed_catching_up gauge",
                    ]
                )
                for feed in config.feeds:
                    label = _prom_label(feed.id)
                    lines.append(
                        f'kcpc_feed_catching_up{{feed_id="{label}"}} {int(feed.id in catching_up_feeds)}'
                    )
                active_feeds = [
                    feed for feed in config.feeds if feed.id in monitor.activity
                ]
                if active_feeds:
                    lines.extend(
                        [
                            "# HELP kcpc_feed_idle_seconds Seconds since the last valid keepalive or event on a feed.",
                            "# TYPE kcpc_feed_idle_seconds gauge",
                        ]
                    )
                    now_mono = time.monotonic()
                    for feed in active_feeds:
                        label = _prom_label(feed.id)
                        lines.append(
                            f'kcpc_feed_idle_seconds{{feed_id="{label}"}} {max(0.0, now_mono - monitor.activity[feed.id]):.3f}'
                        )
            return web.Response(
                text="\n".join(lines) + "\n",
                headers={"Content-Type": "text/plain; version=0.0.4; charset=utf-8"},
            )

        app.router.add_get("/ready", ready)
        app.router.add_get("/metrics", metrics)
        runner = web.AppRunner(app, handle_signals=False)
        await runner.setup()
        feed_tasks: list[asyncio.Task[None]] = []
        deliver_task: asyncio.Task[None] | None = None
        stop_task: asyncio.Task[bool] | None = None
        try:
            site = web.TCPSite(runner, config.host, config.port)
            await site.start()
            logger.info("Daemon listening on %s:%s", config.host, config.port)
            feed_tasks = [
                asyncio.create_task(
                    run_feed(
                        feed, database, config.routes, lock, monitor, wakeup=wakeup
                    )
                )
                for feed in config.feeds
            ]
            tasks = list(feed_tasks)
            if config.bot is not None:
                deliver_task = asyncio.create_task(
                    deliver(
                        database, lock, config.bot, monitor, wakeup=wakeup, stop=stop
                    )
                )
                tasks.append(deliver_task)
            stop_task = asyncio.create_task(stop.wait())
            done, _ = await asyncio.wait(
                [stop_task, *tasks], return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                task.result()
        finally:
            logger.info("Shutting down")
            stop.set()
            for task in feed_tasks:
                task.cancel()
            await asyncio.gather(*feed_tasks, return_exceptions=True)
            if deliver_task is not None and not deliver_task.done():
                try:
                    await asyncio.wait_for(asyncio.shield(deliver_task), timeout=5.0)
                except TimeoutError:
                    deliver_task.cancel()
                    await asyncio.gather(deliver_task, return_exceptions=True)
                except BaseException:
                    deliver_task.cancel()
                    await asyncio.gather(deliver_task, return_exceptions=True)
                    raise
            if stop_task is not None:
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
            await runner.cleanup()


async def run(config: Config) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    installed: list[signal.Signals] = []
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
            installed.append(sig)
        await serve(config, stop)
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the KCPC telemetry daemon")
    parser.add_argument("--config", type=Path, default=Path("config.yaml"))
    args = parser.parse_args()
    try:
        config = load_config(args.config)
    except ValidationError as exc:
        parser.exit(2, f"Invalid configuration: {exc.json(include_input=False)}\n")
    except yaml.YAMLError:
        parser.exit(2, "Invalid configuration: malformed YAML\n")
    except (OSError, ValueError, TypeError) as exc:
        parser.exit(2, f"Invalid configuration: {exc}\n")
    logging.basicConfig(
        level=config.log_level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    # HTTP client diagnostics include full URLs, which may contain credentials.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    asyncio.run(run(config))


if __name__ == "__main__":
    main()
