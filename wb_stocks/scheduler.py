import asyncio
import logging
import time
from contextlib import aclosing, suppress
from dataclasses import dataclass
from pathlib import Path

from watchfiles import awatch

from .csv_input import InputError, identity


STABLE_SECONDS = 0.25
UNREADABLE = object()
LOGGER = logging.getLogger("uvicorn.error")


@dataclass
class FileChange:
    triggered_at: float
    stamp: object
    ready_at: float


def _stamp(source):
    try:
        return identity(source)
    except (OSError, InputError):
        return UNREADABLE


def _directory_identity(directory):
    info = directory.stat()
    return info.st_dev, info.st_ino


def _advance_poll(deadline, now, interval):
    if now < deadline:
        return deadline
    return deadline + (int((now - deadline) / interval) + 1) * interval


async def _watch(source, publish, retry_seconds):
    unavailable = False
    while True:
        try:
            directory = source.parent.resolve()
            directory_id = _directory_identity(directory)
            watched_source = directory / source.name
            changes = awatch(
                directory,
                watch_filter=lambda _change, path: Path(path) == watched_source,
                recursive=False,
                debounce=100,
                step=25,
                rust_timeout=1000,
                yield_on_timeout=True,
            )
            async with aclosing(changes):
                async for batch in changes:
                    if _directory_identity(source.parent) != directory_id:
                        break
                    unavailable = False
                    if batch:
                        publish()
        except (OSError, RuntimeError):
            if not unavailable:
                LOGGER.warning("WebStocks CSV watcher unavailable. Periodic polling continues.")
                unavailable = True
        await asyncio.sleep(retry_seconds)


async def _run(service, trigger, triggered_at):
    try:
        await service.run(mode="auto", trigger=trigger, triggered_at=triggered_at)
    except Exception:
        LOGGER.error("WebStocks failed to complete a local run")


async def schedule(service):
    loop = asyncio.get_running_loop()
    interval = service.config.poll_seconds
    source = service.config.csv_path.absolute()
    next_poll = loop.time() + interval
    changed = asyncio.Event()
    pending = None
    last_stamp = _stamp(source)

    def publish():
        nonlocal pending
        now = time.time()
        stamp = _stamp(source)
        if pending is None and stamp == last_stamp:
            return
        pending = FileChange(
            pending.triggered_at if pending else now, stamp, loop.time() + STABLE_SECONDS
        )
        changed.set()

    watcher = asyncio.create_task(_watch(source, publish, min(interval / 2, 5)))
    try:
        await _run(service, "startup", time.time())
        next_poll = _advance_poll(next_poll, loop.time(), interval)
        while True:
            now = loop.time()
            if pending is not None:
                if now >= pending.ready_at:
                    stamp = _stamp(source)
                    if stamp != pending.stamp:
                        pending.stamp = stamp
                        pending.ready_at = now + STABLE_SECONDS
                    else:
                        change, pending = pending, None
                        if stamp != last_stamp:
                            last_stamp = stamp
                            await _run(service, "file_event", change.triggered_at)
                            next_poll = _advance_poll(next_poll, loop.time(), interval)
                        continue
                deadline = pending.ready_at
            elif now >= next_poll:
                last_stamp = _stamp(source)
                await _run(service, "poll", time.time())
                next_poll = _advance_poll(next_poll, loop.time(), interval)
                continue
            else:
                deadline = next_poll

            changed.clear()
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(changed.wait(), max(0, deadline - loop.time()))
    finally:
        watcher.cancel()
        with suppress(asyncio.CancelledError):
            await watcher
