import asyncio
import time
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace

from wb_stocks import scheduler


class FakeService:
    def __init__(self, path, poll_seconds):
        self.config = SimpleNamespace(csv_path=path, poll_seconds=poll_seconds)
        self.runs = asyncio.Queue()
        self.release_startup = asyncio.Event()
        self.active = False

    async def run(self, *, mode, triggered_at, trigger):
        assert mode == "auto"
        assert not self.active
        self.active = True
        try:
            path = self.config.csv_path
            contents = path.read_text() if path.exists() else None
            self.runs.put_nowait((trigger, triggered_at, contents))
            if trigger == "startup":
                await self.release_startup.wait()
        finally:
            self.active = False


async def next_run(service):
    return await asyncio.wait_for(service.runs.get(), 2)


async def stop(task):
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


def test_active_run_coalesces_file_events_and_ignores_other_paths(tmp_path, monkeypatch):
    async def exercise():
        source = tmp_path / "stocks.csv"
        source.write_text("first")
        service = FakeService(source, 5)
        events = asyncio.Queue()
        received = asyncio.Queue()

        async def watch(directory, **options):
            assert directory == tmp_path.resolve()
            assert options["recursive"] is False
            while True:
                path = await events.get()
                if options["watch_filter"](None, str(path)):
                    yield {(None, str(path))}
                received.put_nowait(path)

        monkeypatch.setattr(scheduler, "awatch", watch)
        monkeypatch.setattr(scheduler, "STABLE_SECONDS", 0.02)
        task = asyncio.create_task(scheduler.schedule(service))
        try:
            assert (await next_run(service))[::2] == ("startup", "first")
            events.put_nowait(tmp_path / "other.csv")
            await received.get()
            first_change = time.time()
            source.unlink()
            events.put_nowait(source)
            await received.get()
            second_change = time.time()
            replacement = tmp_path / "stocks.tmp"
            replacement.write_text("replacement")
            replacement.replace(source)
            events.put_nowait(source)
            await received.get()
            assert service.runs.empty()
            service.release_startup.set()
            trigger, triggered_at, contents = await next_run(service)
            assert (trigger, contents) == ("file_event", "replacement")
            assert first_change <= triggered_at <= second_change

            events.put_nowait(source)
            await received.get()
            await asyncio.sleep(0.06)
            assert service.runs.empty()
        finally:
            await stop(task)

    asyncio.run(exercise())


def test_poll_runs_after_watcher_failure_and_watcher_recovers(tmp_path, monkeypatch):
    async def exercise():
        source = tmp_path / "exchange" / "stocks.csv"
        service = FakeService(source, 0.12)
        service.release_startup.set()
        watching = asyncio.Event()
        event = asyncio.Event()

        async def watch(directory, **options):
            if not Path(directory).is_dir():
                raise FileNotFoundError(directory)
            watching.set()
            await event.wait()
            yield {(None, str(source))}

        monkeypatch.setattr(scheduler, "awatch", watch)
        monkeypatch.setattr(scheduler, "STABLE_SECONDS", 0.02)
        task = asyncio.create_task(scheduler.schedule(service))
        try:
            assert (await next_run(service))[::2] == ("startup", None)
            assert (await next_run(service))[::2] == ("poll", None)
            source.parent.mkdir()
            await asyncio.wait_for(watching.wait(), 2)
            source.write_text("recovered")
            event.set()
            assert (await next_run(service))[::2] == ("file_event", "recovered")
        finally:
            await stop(task)

    asyncio.run(exercise())


def test_native_watcher_sees_atomic_replace_and_delete(tmp_path, monkeypatch):
    original_watch = scheduler.awatch

    async def exercise():
        source = tmp_path / "stocks.csv"
        source.write_text("first")
        service = FakeService(source, 60)
        service.release_startup.set()
        watching = asyncio.Event()

        async def watch(directory, **options):
            options["rust_timeout"] = 50
            async for batch in original_watch(directory, **options):
                watching.set()
                yield batch

        monkeypatch.setattr(scheduler, "awatch", watch)
        task = asyncio.create_task(scheduler.schedule(service))
        try:
            assert (await next_run(service))[::2] == ("startup", "first")
            await asyncio.wait_for(watching.wait(), 2)
            replacement = tmp_path / "stocks.tmp"
            replacement.write_text("replacement")
            replacement.replace(source)
            assert (await next_run(service))[::2] == ("file_event", "replacement")
            source.unlink()
            assert (await next_run(service))[::2] == ("file_event", None)
        finally:
            await stop(task)

    asyncio.run(exercise())
