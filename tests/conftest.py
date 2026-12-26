from __future__ import annotations

import asyncio
import contextlib
import time
from pathlib import Path

import pytest
from aiohttp.test_utils import TestServer
from fake_bale import FakeBale, token
from fake_telegram import OWNER, TOKEN, FakeTelegram

from bale_inbox import bridge
from bale_inbox.bale.client import BaleUser
from bale_inbox.bridge import Bridge
from bale_inbox.store import Store
from bale_inbox.telegram import Pacer, Telegram


async def eventually(check, timeout: float = 8.0):
    """Wait until `check` returns something true, and return it."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            if result := check():
                return result
            problem = None
        except (AssertionError, AttributeError, StopIteration) as error:  # not there yet
            problem = error
        if time.monotonic() > deadline:
            raise AssertionError(f"never happened: {problem or check}")
        await asyncio.sleep(0.01)


class Hold:
    """Telegram's rate limit holds every new message back until `release`."""

    def __init__(self, pacer) -> None:
        self.waiting = 0
        self._turn, self._released = pacer.wait, asyncio.Event()
        pacer.wait = self._wait

    async def _wait(self) -> None:
        self.waiting += 1
        await self._released.wait()
        await self._turn()

    def release(self) -> None:
        self._released.set()


class World:
    """The real bridge between two fake servers."""

    def __init__(self, directory: Path) -> None:
        self.dir = directory
        self.bale, self.telegram = FakeBale(), FakeTelegram()
        self.options: dict = {}
        self._task: asyncio.Task | None = None

    async def open(self) -> None:
        self._bale_server = TestServer(self.bale.app())
        self._telegram_server = TestServer(self.telegram.app())
        await self._bale_server.start_server()
        await self._telegram_server.start_server()
        self.bale.url = str(self._bale_server.make_url("")).rstrip("/")
        self.bale.past = 3_600_000  # old chats predate the bridge

    async def start(self, wait: bool = True) -> None:
        """Launch the bridge, as launchd would. State comes from disk only."""
        self.store = Store(self.dir / "bridge.sqlite3")
        self._api = Telegram(
            TOKEN, OWNER, base=str(self._telegram_server.make_url("")), pacer=Pacer(1e6, 1000)
        )
        self.user = BaleUser(
            token=token(),
            ws_url=self.bale.url.replace("http", "ws") + "/ws/",
            request_timeout=1,
            ping_interval=0.2,
            ping_timeout=1,
            max_backoff=0.1,
        )
        options = {"status_delay": 0.05, "poll_wait": 50, "sweep_seconds": 3600} | self.options
        self.bridge = Bridge(self.store, self.user, self._api, self.dir / "media", **options)
        self._task = asyncio.create_task(self.bridge.run())
        if wait:
            await eventually(lambda: self.user.online and self.store.get("swept"))
        self.bale.past = 0

    async def stop(self) -> None:
        """End the process. Nothing is flushed or finished on the way out."""
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
            await self.user.close()
            await self._api.close()
            self.store.close()

    async def restart(self) -> None:
        await self.stop()
        await self.start()

    async def close(self) -> None:
        await self.stop()
        await self._bale_server.close()
        await self._telegram_server.close()

    async def sync(self, peer, name: str, first: str = "hello") -> int:
        """Someone writes, and the owner presses Sync. Returns the topic."""
        await self.bale.write(peer, peer.id if peer.type == 1 else 2001, first)
        await eventually(lambda: self.telegram.panel(name))
        self.telegram.press(self.telegram.panel(name), "Sync")
        await eventually(lambda: any(first in line for line in self.telegram.chat(name)))
        await eventually(lambda: self.telegram.panel(name).text.startswith("Synced"))
        return self.telegram.topic(name)

    def hold(self) -> Hold:
        return Hold(self._api._pacer)

    async def delivered(self) -> None:
        """Wait until the bridge has finished what it was copying to Telegram."""
        await eventually(lambda: not self.bridge.deliveries._running)

    def later(self, seconds: float) -> None:
        """Let time pass on Bale, for its next messages."""
        self.bale.clock = max(self.bale.clock, self.bale.now()) + int(seconds * 1000)

    async def quiet(self, seconds: float = 0.4) -> None:
        """Give something that must not happen the time to happen."""
        await asyncio.sleep(seconds)


@pytest.fixture
async def world(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, "PAUSE", 0.2)
    monkeypatch.setattr(bridge, "SETTLE", 0.5, raising=False)
    world = World(tmp_path)
    await world.open()
    try:
        yield world
    finally:
        await world.close()
