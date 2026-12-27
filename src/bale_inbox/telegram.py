"""A small Telegram Bot API client. The bot token never appears in an error or a log line."""

from __future__ import annotations

import asyncio
import json
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import aiohttp

DOWNLOAD_LIMIT = 20 * 1024 * 1024  # what the hosted Bot API lets a bot fetch
UPLOAD_LIMIT = 50 * 1024 * 1024
PHOTO_LIMIT = 10 * 1024 * 1024
TEXT_LIMIT = 4096  # UTF-16 code units
CAPTION_LIMIT = 1024
ANSWER_LIMIT = 200


class TelegramError(Exception):
    def __init__(self, code: int, description: str) -> None:
        super().__init__(f"Telegram error {code}: {description}")
        self.code = code
        self.description = description


class TelegramUnavailable(TelegramError):
    """No usable answer: a network problem, a server error or a flood limit."""


class TopicGone(TelegramError):
    """The topic no longer exists, so nothing was shown in it."""


class Misfiled(TopicGone):
    """Telegram took a message for this topic but filed it elsewhere. It was removed again."""


class Withdrawn(Exception):
    """The message was no longer wanted when its turn came. Nothing was sent."""


Allowed = Callable[[], bool]


_TOPIC_GONE = re.compile(r"thread not found|TOPIC_(ID_INVALID|DELETED|NOT_FOUND)", re.IGNORECASE)


class Pacer:
    """Allow a short burst, then about one message per second, Telegram's per-chat limit."""

    def __init__(self, rate: float = 1.0, burst: int = 20) -> None:
        self._rate, self._burst = rate, burst
        self._tokens, self._at = float(burst), time.monotonic()
        self._blocked_until = 0.0
        self._lock = asyncio.Lock()

    def block(self, seconds: float) -> None:
        self._blocked_until = max(self._blocked_until, time.monotonic() + seconds)

    async def wait(self) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                if now < self._blocked_until:
                    await asyncio.sleep(self._blocked_until - now)
                    continue
                self._tokens = min(self._burst, self._tokens + (now - self._at) * self._rate)
                self._at = now
                if self._tokens >= 1:
                    self._tokens -= 1
                    return
                await asyncio.sleep((1 - self._tokens) / self._rate)


class Telegram:
    def __init__(
        self,
        token: str,
        owner: int,
        *,
        base: str = "https://api.telegram.org",
        pacer: Pacer | None = None,
    ) -> None:
        self._token, self._base = token, base.rstrip("/")
        self.owner = owner
        self._pacer = pacer or Pacer()
        self._http: aiohttp.ClientSession | None = None
        self._icons: dict[str | None, str | None] | None = None  # Telegram's topic icons, by emoji

    async def close(self) -> None:
        if self._http:
            await self._http.close()
            self._http = None

    def _session(self) -> aiohttp.ClientSession:
        if self._http is None:
            self._http = aiohttp.ClientSession()
        return self._http

    async def call(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        file: tuple[str, Path, str, str] | None = None,
        timeout: float = 30,
        allowed: Allowed | None = None,
    ) -> Any:
        """Call one method. `file` is (field, path, file name, MIME type).

        A message can wait a long time for its turn. `allowed` is asked right before it leaves.
        """
        params = {k: v for k, v in (params or {}).items() if v is not None}
        # Reactions can change many old messages at once, so their edits wait in line too.
        paced = method.startswith("send") or method == "editMessageReplyMarkup"
        for _ in range(5):
            if paced:
                await self._pacer.wait()
            if allowed and not allowed():
                raise Withdrawn
            status, answer = await self._post(method, params, file, timeout)
            if answer.get("ok"):
                return answer.get("result")
            code = int(answer.get("error_code") or status)
            description = str(answer.get("description") or "no description")
            if code == 429:
                delay = float((answer.get("parameters") or {}).get("retry_after", 5))
                self._pacer.block(delay)
                if not paced:
                    await asyncio.sleep(delay)
                continue
            if code >= 500:
                raise TelegramUnavailable(code, description)
            if code == 400 and _TOPIC_GONE.search(description):
                raise TopicGone(code, description)
            raise TelegramError(code, description)
        raise TelegramUnavailable(429, "flood limit")

    async def _post(
        self,
        method: str,
        params: dict[str, Any],
        file: tuple[str, Path, str, str] | None,
        timeout: float,
    ) -> tuple[int, dict[str, Any]]:
        url = f"{self._base}/bot{self._token}/{method}"
        limit = aiohttp.ClientTimeout(total=timeout, sock_connect=15)
        try:
            if file is None:
                return await self._answer(self._session().post(url, json=params, timeout=limit))
            field, path, name, mime = file
            with path.open("rb") as source:
                form = aiohttp.FormData(quote_fields=False)  # or a Persian name arrives as %D9
                for key, value in params.items():
                    form.add_field(key, value if isinstance(value, str) else json.dumps(value))
                form.add_field(field, source, filename=name, content_type=mime)
                return await self._answer(self._session().post(url, data=form, timeout=limit))
        except (aiohttp.ClientError, OSError, TimeoutError, ValueError) as error:
            # aiohttp errors can carry the URL, and the URL carries the token.
            raise TelegramUnavailable(0, type(error).__name__) from None

    @staticmethod
    async def _answer(request: Any) -> tuple[int, dict[str, Any]]:
        async with request as response:
            try:
                answer = await response.json(content_type=None)
            except ValueError:
                if response.status != 413:  # a proxy's "too large" is final, the rest may pass
                    raise
                answer = {}
            return response.status, answer if isinstance(answer, dict) else {}

    async def updates(self, offset: int | None, wait: int) -> list[dict[str, Any]]:
        return await self.call(
            "getUpdates",
            {
                "offset": offset,
                "timeout": wait,
                "allowed_updates": ["message", "edited_message", "callback_query"],
            },
            timeout=wait + 20,
        )

    async def send_text(
        self,
        text: str,
        topic: int | None = None,
        *,
        entities: list[dict[str, Any]] | None = None,
        reply_to: int | None = None,
        buttons: list[list[dict[str, str]]] | None = None,
        silent: bool = False,
        allowed: Allowed | None = None,
    ) -> int:
        params = self._target(topic, reply_to, silent)
        params |= {"text": text, "entities": entities or None}
        if buttons:
            params["reply_markup"] = {"inline_keyboard": buttons}
        return await self._sent("sendMessage", params, topic, None, allowed)

    async def send_media(
        self,
        kind: str,
        path: Path,
        name: str,
        mime: str,
        topic: int,
        *,
        caption: str = "",
        entities: list[dict[str, Any]] | None = None,
        reply_to: int | None = None,
        silent: bool = False,
        allowed: Allowed | None = None,
    ) -> int:
        method, field = {
            "photo": ("sendPhoto", "photo"),
            "video": ("sendVideo", "video"),
            "gif": ("sendAnimation", "animation"),
            "voice": ("sendVoice", "voice"),
            "audio": ("sendAudio", "audio"),
            "sticker": ("sendSticker", "sticker"),  # shows no caption
        }.get(kind, ("sendDocument", "document"))
        params = self._target(topic, reply_to, silent)
        params |= {"caption": caption or None, "caption_entities": entities or None}
        return await self._sent(method, params, topic, (field, path, name, mime), allowed)

    def _target(self, topic: int | None, reply_to: int | None, silent: bool) -> dict[str, Any]:
        reply = {"message_id": reply_to, "allow_sending_without_reply": True} if reply_to else None
        return {
            "chat_id": self.owner,
            "message_thread_id": topic,
            "reply_parameters": reply,
            "disable_notification": silent or None,
        }

    async def _sent(
        self,
        method: str,
        params: dict[str, Any],
        topic: int | None,
        file: tuple[str, Path, str, str] | None,
        allowed: Allowed | None,
    ) -> int:
        timeout = 600 if file else 30
        message = await self.call(method, params, file=file, timeout=timeout, allowed=allowed)
        if topic is not None and message.get("message_thread_id") != topic:
            # Never leave one chat's message in another chat's topic, or outside all of them.
            await self.delete(message["message_id"])
            raise Misfiled(400, "message landed in another topic")
        return message["message_id"]

    async def edit_text(
        self,
        message_id: int,
        text: str,
        *,
        entities: list[dict[str, Any]] | None = None,
        buttons: list[list[dict[str, str]]] | None = None,
        allowed: Allowed | None = None,
    ) -> bool:
        """Edit a message of the bot. False if the message is gone."""
        try:
            await self.call(
                "editMessageText",
                {
                    "chat_id": self.owner,
                    "message_id": message_id,
                    "text": text,
                    "entities": entities or None,
                    "reply_markup": {"inline_keyboard": buttons or []},
                },
                allowed=allowed,
            )
        except TelegramUnavailable:
            raise
        except TelegramError as error:
            return "not modified" in error.description
        return True

    async def edit_buttons(
        self, message_id: int, buttons: list[list[dict[str, str]]], allowed: Allowed | None = None
    ) -> None:
        """Replace the buttons and leave the message itself. A message that is gone is fine."""
        params = {
            "chat_id": self.owner,
            "message_id": message_id,
            "reply_markup": {"inline_keyboard": buttons},
        }
        await self._quiet("editMessageReplyMarkup", params, allowed)

    async def delete(self, message_id: int, allowed: Allowed | None = None) -> None:
        params = {"chat_id": self.owner, "message_id": message_id}
        await self._quiet("deleteMessage", params, allowed)

    async def react(self, message_id: int, emoji: str | None) -> None:
        reaction = [{"type": "emoji", "emoji": emoji}] if emoji else []
        await self._quiet(
            "setMessageReaction",
            {"chat_id": self.owner, "message_id": message_id, "reaction": reaction},
        )

    async def answer(self, callback_id: str, text: str) -> None:
        await self._quiet("answerCallbackQuery", {"callback_query_id": callback_id, "text": text})

    async def _quiet(
        self, method: str, params: dict[str, Any], allowed: Allowed | None = None
    ) -> None:
        """For cosmetic calls: a refusal, such as a message that is gone, does not matter."""
        try:
            await self.call(method, params, allowed=allowed)
        except TelegramUnavailable:
            raise
        except TelegramError as error:
            if error.code in (401, 403) and allowed:  # a revoked token or a blocked bot
                raise

    async def create_topic(self, name: str, icon: str) -> int:
        """Open a topic. One without its icon is better than none."""
        params = {"chat_id": self.owner, "name": name}
        if icon_id := await self._icon(icon):
            with_icon = {**params, "icon_custom_emoji_id": icon_id}
            try:
                return (await self.call("createForumTopic", with_icon))["message_thread_id"]
            except TelegramError as error:
                if error.code != 400:
                    raise
        return (await self.call("createForumTopic", params))["message_thread_id"]

    async def _icon(self, emoji: str) -> str | None:
        if self._icons is None:
            try:
                stickers = await self.call("getForumTopicIconStickers")
            except TelegramError:
                return None  # the next topic asks again
            self._icons = {s.get("emoji"): s.get("custom_emoji_id") for s in stickers}
        return self._icons.get(emoji)

    async def delete_topic(self, topic: int) -> None:
        """Delete a topic with everything in it."""
        await self.call("deleteForumTopic", {"chat_id": self.owner, "message_thread_id": topic})

    async def download(self, file_id: str, path: Path) -> None:
        info = await self.call("getFile", {"file_id": file_id})
        url = f"{self._base}/file/bot{self._token}/{info['file_path']}"
        size = 0
        try:
            limit = aiohttp.ClientTimeout(total=600, sock_connect=15)
            async with self._session().get(url, timeout=limit) as response:
                if response.status != 200:
                    raise TelegramUnavailable(response.status, "file download failed")
                with path.open("wb") as target:
                    async for chunk in response.content.iter_chunked(65536):
                        size += len(chunk)
                        if size > DOWNLOAD_LIMIT:
                            raise TelegramError(400, "file is too big")
                        target.write(chunk)
        except (aiohttp.ClientError, OSError, TimeoutError) as error:
            raise TelegramUnavailable(0, type(error).__name__) from None


def utf16(text: str) -> int:
    """Length in UTF-16 code units, the unit of every Telegram limit and entity offset."""
    return len(text.encode("utf-16-le", "surrogatepass")) // 2
