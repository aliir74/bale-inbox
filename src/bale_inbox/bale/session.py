"""aiobale's WebSocket session with exact decoding and explicit failure modes."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from email.utils import parsedate_to_datetime
from typing import Any

import aiohttp
from aiobale.client.session.aiohttp import AiohttpSession
from aiobale.client.session.base import BALE_URL, BALE_WS
from aiobale.types import IntValue, Request

from .models import Hint, parse_reacted, parse_update
from .wire import Message, WireError

log = logging.getLogger(__name__)

REQUEST_TIMEOUT = 30.0  # aiobale waits 5 s, which is short for a slow route to Iran


class BaleError(Exception):
    """Base of every error the bridge sees from Bale."""


class NotConnected(BaleError):
    """There is no connection. Nothing was sent."""


class NoAnswer(BaleError):
    """The request may or may not have reached Bale."""


class Refused(BaleError):
    """Bale answered with an error."""

    # gRPC codes that do not prove the request had no effect: cancelled, unknown,
    # deadline, exhausted, aborted, internal, unavailable.
    _UNCERTAIN = frozenset({1, 2, 4, 8, 10, 13, 14})

    def __init__(self, code: int, message: str) -> None:
        super().__init__(f"Bale error {code}")
        self.code = code
        self.message = message

    @property
    def final(self) -> bool:
        return self.code not in self._UNCERTAIN


class BaleSession(AiohttpSession):
    def __init__(
        self,
        on_hint: Callable[[Hint], None],
        on_reacted: Callable[[int], None],
        ws_url: str = BALE_WS,
        post_url: str = BALE_URL,
        timeout: float = REQUEST_TIMEOUT,
    ) -> None:
        super().__init__(ws_url=ws_url, post_url=post_url, timeout=timeout)
        self._on_hint, self._on_reacted = on_hint, on_reacted
        self._ping_number = 0

    async def connect(self, token: str) -> None:
        if self.session is None or self.session.closed:
            # Uploads share this session and can take minutes, so there is no total limit.
            self.session = self._create_client_session(
                aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=900)
            )
        self.ws = await self.session.ws_connect(
            self.ws_url, headers=self._build_headers(token), origin="https://web.bale.ai"
        )
        self._running = True

    async def clock(self) -> int | None:
        """How far Bale's clock is ahead of this one at most, in ms. None if Bale does not say.

        The WebSocket carries no time, but the same server dates its answer to a plain request.
        This request needs no login and does not carry one.
        """
        if self.session is None or self.session.closed:
            return None
        url = self.ws_url.replace("ws", "http", 1)
        asked = time.time()
        try:
            limit = aiohttp.ClientTimeout(total=10)
            async with self.session.get(url, timeout=limit, allow_redirects=False) as answer:
                date = parsedate_to_datetime(answer.headers["Date"]).timestamp()
        except (aiohttp.ClientError, OSError, TimeoutError, KeyError, ValueError):
            return None
        # The date has whole seconds and was written after the request left.
        return int((date + 1 - asked) * 1000) + 1

    async def listen(self) -> None:
        """Read frames until the connection ends."""
        assert self.ws is not None
        try:
            async for frame in self.ws:
                if frame.type == aiohttp.WSMsgType.BINARY:
                    self.feed(frame.data)
        finally:
            self._running = False
            self.fail_pending()

    def feed(self, data: bytes) -> None:
        try:
            envelope = Message(data)
            if response := envelope.sub(1):
                self._resolve(response.int(3), response)
            elif update := envelope.sub(2):
                body = update.sub(1)
                event = body.sub(1) if body else None
                hint = parse_update(event) if event else None
                if hint:
                    self._on_hint(hint)
                other = body.sub(5) if body else None  # updates of a second kind
                if other and (message_id := parse_reacted(other)):
                    self._on_reacted(message_id)
            elif pong := envelope.sub(4):
                self._resolve(f"ping_{pong.int(1)}", pong)
        except WireError:
            # The periodic sweep finds any message this push announced.
            log.warning("Ignored a Bale frame that could not be read")

    def _resolve(self, key: str | int, value: Message) -> None:
        future = self._pending_requests.pop(key, None)
        if future and not future.done():
            future.set_result(value)

    def fail_pending(self) -> None:
        pending, self._pending_requests = self._pending_requests, {}
        for future in pending.values():
            if not future.done():
                future.set_exception(NoAnswer("connection lost"))

    async def _exchange(self, key: str | int, payload: bytes, timeout: float) -> Message:
        if not self._running or self.ws is None or self.ws.closed:
            raise NotConnected
        future: asyncio.Future[Message] = asyncio.get_running_loop().create_future()
        self._pending_requests[key] = future
        try:
            async with asyncio.timeout(timeout):
                await self.ws.send_bytes(payload)
                return await future
        except (TimeoutError, OSError, aiohttp.ClientError) as error:
            raise NoAnswer(type(error).__name__) from None
        finally:
            self._pending_requests.pop(key, None)

    async def call(self, method: Any) -> Message:
        """Run an aiobale method and return its undecoded result."""
        number = self._next_request_id()
        response = await self._exchange(number, self.build_payload(method, number), self.timeout)
        if error := response.sub(1):
            raise Refused(error.int(1), error.text(2))
        return response.sub(2) or Message(b"")

    async def make_request(self, method: Any, timeout: float | None = None) -> Any:
        """The path aiobale's own client uses. The bridge needs it for file URLs only."""
        number = self._next_request_id()
        payload = self.build_payload(method, number)
        response = await self._exchange(number, payload, timeout or self.timeout)
        if error := response.sub(1):
            raise Refused(error.int(1), error.text(2))
        return self.decode_result(self.decoder(response.bytes(2)), method)

    async def post(self, *args: Any, **kwargs: Any) -> Any:
        """aiobale falls back to HTTP without a connection. The bridge waits instead."""
        raise NotConnected

    async def ping(self, timeout: float) -> None:
        self._ping_number += 1
        request = Request(ping=IntValue(value=self._ping_number))
        payload = self.encoder(request.model_dump(by_alias=True, exclude_none=True))
        await self._exchange(f"ping_{self._ping_number}", payload, timeout)
