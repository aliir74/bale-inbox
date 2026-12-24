"""Run work one item at a time per key, and different keys side by side.

Each chat gets its own lane, so its messages stay in order while a slow video in one chat
never holds up a text in another.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

from .log import describe

log = logging.getLogger(__name__)

Work = Callable[[int], Awaitable[float | None]]


def backoff(failures: int, limit: float) -> float:
    """2, 4, 8 seconds and so on, up to `limit`."""
    return min(2.0 ** min(failures, 30), limit)


class Lanes:
    """`work(key)` does all it can now. It may return seconds to wait before another try."""

    def __init__(self, name: str, work: Work, parallel: int = 8, max_backoff: float = 300) -> None:
        self._name, self._work = name, work
        self._slots = asyncio.Semaphore(parallel)
        self._max_backoff = max_backoff
        self._running: dict[int, asyncio.Task[None]] = {}
        self._again: set[int] = set()
        self._timers: dict[int, asyncio.TimerHandle] = {}
        self._failures: dict[int, int] = {}
        self._closed = False

    def kick(self, key: int, delay: float = 0) -> None:
        """Ask for a run. A kick during a run causes exactly one more run."""
        if self._closed:
            return
        if delay > 0:
            if key in self._running:
                self._again.add(key)
            elif key not in self._timers:
                self._timers[key] = asyncio.get_running_loop().call_later(delay, self._fire, key)
            return
        if key in self._running:
            self._again.add(key)
            return
        if timer := self._timers.pop(key, None):
            timer.cancel()
        self._running[key] = asyncio.create_task(self._run(key), name=f"{self._name}-{key}")

    def waiting(self, key: int) -> bool:
        """A later run is planned already."""
        return key in self._timers

    def _fire(self, key: int) -> None:
        self._timers.pop(key, None)
        self.kick(key)

    async def _run(self, key: int) -> None:
        delay: float | None = None
        try:
            while True:
                self._again.discard(key)
                try:
                    async with self._slots:
                        delay = await self._work(key)
                    self._failures.pop(key, None)
                except Exception as error:
                    failures = self._failures[key] = self._failures.get(key, 0) + 1
                    delay = backoff(failures, self._max_backoff)
                    log.error("%s failed: %s", self._name, describe(error))
                    if key in self._again:
                        delay = min(delay, 1.0)
                    break
                if key not in self._again:
                    break
        finally:
            del self._running[key]
            if delay is not None and not self._closed:
                self.kick(key, max(delay, 0.001))

    async def close(self) -> None:
        self._closed = True
        for timer in self._timers.values():
            timer.cancel()
        tasks = list(self._running.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
