"""The owner's Bale account: a persistent connection plus the few calls the bridge needs."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import secrets
from collections.abc import Callable
from pathlib import Path

import aiohttp
from aiobale import Client
from aiobale.client.session.base import BALE_URL, BALE_WS
from aiobale.enums import ChatType, ListLoadMode, SendType
from aiobale.exceptions import AiobaleError
from aiobale.methods import (
    GetFullGroup,
    GetMessageReactionsList,
    GetMessagesReactions,
    LoadDialogs,
    LoadHistory,
    LoadUsers,
    MessageRead,
    SendMessage,
)
from aiobale.types import (
    AudioExt,
    Chat,
    DocumentMessage,
    DocumentsExt,
    FileInput,
    InfoMessage,
    InfoPeer,
    IntValue,
    MessageCaption,
    MessageContent,
    OtherMessage,
    PhotoExt,
    ShortPeer,
    TextMessage,
    VideoExt,
    VoiceExt,
)
from aiobale.types import Peer as WirePeer

from .models import (
    USER,
    BaleMessage,
    Dialog,
    Hint,
    Media,
    Peer,
    PeerInfo,
    Reaction,
    parse_dialog,
    parse_group,
    parse_message,
    parse_reactions,
    parse_user,
)
from .session import BaleError, BaleSession, NoAnswer
from .wire import WireError

log = logging.getLogger(__name__)

PAGE = 50
_SEND_TYPES = {
    "photo": SendType.PHOTO,
    "video": SendType.VIDEO,
    "voice": SendType.VOICE,
    "gif": SendType.GIF,
    "audio": SendType.AUDIO,
    "file": SendType.DOCUMENT,
}


# What aiobale's file transfers can raise when the network or the server lets them down.
_TRANSFER_ERRORS = (
    AiobaleError, aiohttp.ClientError, OSError, TimeoutError,
    AttributeError, RuntimeError, ValueError,
)  # fmt: skip


class TooLong(NoAnswer):
    """History is too long to prove that a message is missing."""


def new_message_id() -> int:
    """Bale message ids are random 16-digit numbers picked by the sending client."""
    return 10**15 + secrets.randbelow(9 * 10**15)


class BaleUser:
    def __init__(
        self,
        session_file: Path | None = None,
        token: str | None = None,
        *,
        ws_url: str = BALE_WS,
        post_url: str = BALE_URL,
        request_timeout: float = 30.0,
        ping_interval: float = 5.0,
        ping_timeout: float = 20.0,
        max_backoff: float = 60.0,
    ) -> None:
        self.on_hint: Callable[[Hint], None] = lambda hint: None
        self.on_reacted: Callable[[int], None] = lambda message_id: None
        self.on_online: Callable[[], None] = lambda: None
        self.on_rejected: Callable[[], None] = lambda: None
        self.session = BaleSession(
            lambda hint: self.on_hint(hint),
            lambda message_id: self.on_reacted(message_id),
            ws_url,
            post_url,
            request_timeout,
        )
        self._client = Client(session=self.session, session_file=session_file, token=token)
        if not self._client.token or not self._client.id:
            raise BaleError("No usable Bale session. Run: bale-inbox login")
        self.me: int = self._client.id
        self.online = False
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
        self._max_backoff = max_backoff

    # ---- connection ----

    async def run(self) -> None:
        """Stay connected until cancelled. aiobale's own loop has no hook for a reconnect."""
        delay = min(1.0, self._max_backoff)
        while True:
            rejected = False
            try:
                await self._connection()
            except aiohttp.WSServerHandshakeError as error:
                rejected = error.status in (401, 403)
                log.warning("Bale refused the connection (HTTP %d)", error.status)
            except (BaleError, OSError, TimeoutError, aiohttp.ClientError) as error:
                log.warning("Bale connection lost (%s)", type(error).__name__)
            if self.online:
                delay = min(1.0, self._max_backoff)
            self.online = False
            if rejected:
                self.on_rejected()
                delay = self._max_backoff
            await asyncio.sleep(delay * random.uniform(0.8, 1.2))
            delay = min(delay * 2, self._max_backoff)

    async def _connection(self) -> None:
        listener: asyncio.Task[None] | None = None
        try:
            async with asyncio.timeout(60):
                await self.session.connect(self._client.token)
                await self.session.handshake_request()
            listener = asyncio.create_task(self.session.listen())
            await self.session.ping(self._ping_timeout)  # the first answer proves the link
            self.online = True
            log.info("Bale connected")
            self.on_online()
            while True:
                done, _ = await asyncio.wait({listener}, timeout=self._ping_interval)
                if done:
                    raise NoAnswer("connection closed")
                await self.session.ping(self._ping_timeout)
        finally:
            if listener:
                listener.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await listener
            self.session.fail_pending()
            await self.session.close()

    async def close(self) -> None:
        await self.session.close()

    # ---- reading ----

    async def dialogs(self, before: int = -1, limit: int = PAGE) -> list[Dialog]:
        call = LoadDialogs(offset_date=before, limit=limit, exclude_pinned=False)
        found = []
        for raw in (await self._read(call)).subs(3):
            with contextlib.suppress(WireError):
                found.append(parse_dialog(raw))
        return found

    async def history(self, peer: Peer, before: int = -1, limit: int = PAGE) -> list[BaleMessage]:
        call = LoadHistory(
            peer=_wire(peer), offset_date=before, load_mode=ListLoadMode.BACKWARD, limit=limit
        )
        found = []
        for raw in (await self._read(call)).subs(1):
            try:
                found.append(parse_message(raw))
            except WireError:
                log.warning("Skipped a Bale message that could not be read")
        return found

    async def messages_since(
        self, peer: Peer, since: int, cap: int
    ) -> tuple[list[BaleMessage], bool]:
        """Messages dated `since` or later, oldest first, and whether `cap` cut older ones off."""
        found: dict[int, BaleMessage] = {}
        before, limit = -1, 20
        complete = False
        while len(found) <= cap:
            page = await self.history(peer, before, limit)
            fresh = [m for m in page if m.id not in found]
            if not fresh:
                # A full page of known messages is a dead end, not the start of the chat: they
                # all share one date, and Bale can only page by date.
                complete = len(page) < limit
                break
            found.update((m.id, m) for m in fresh)
            oldest = min(m.date for m in page)
            if oldest < since:
                complete = True
                break
            before = oldest + 1  # several messages can share a date across a page border
            limit = PAGE
        wanted = sorted((m for m in found.values() if m.date >= since), key=lambda m: m.date)
        truncated = not complete or len(wanted) > cap
        return wanted[-cap:], truncated

    async def find_message(self, peer: Peer, message_id: int, since: int) -> int | None:
        """The date of a message in history, or None if it is certainly not there.

        Raises TooLong if there is too much history since `since` to be sure.
        """
        messages, truncated = await self.messages_since(peer, since, 1000)
        for message in messages:
            if message.id == message_id:
                return message.date
        if truncated:
            raise TooLong("history too long")
        return None

    async def describe(self, peer: Peer) -> PeerInfo:
        """Name and kind of a chat. Raises if Bale does not say, so the caller never guesses."""
        if peer.type == USER:
            for user_id, info in await self._users([peer.id]):
                if user_id == peer.id:
                    return info
        else:
            group = (await self._read(GetFullGroup(group=ShortPeer(id=peer.id)))).sub(1)
            if group and group.int(1) == peer.id:
                return parse_group(group)
        raise NoAnswer("Bale did not describe this chat")

    async def user_names(self, ids: list[int]) -> dict[int, str]:
        names: dict[int, str] = {}
        for start in range(0, len(ids), PAGE):
            for user_id, info in await self._users(ids[start : start + PAGE]):
                names[user_id] = info.title
        return names

    async def reactions(
        self, peer: Peer, messages: list[tuple[int, int]]
    ) -> dict[int, list[Reaction]]:
        """Reactions to these messages, given as id and date. An empty list means none."""
        refs = [OtherMessage(message_id=i, date=date) for i, date in messages]
        call = GetMessagesReactions(
            peer=_wire(peer), message_ids=refs, origin_peer=_wire(peer), origin_message_ids=refs
        )
        found = {}
        for raw in (await self._read(call)).subs(1):
            with contextlib.suppress(WireError):
                message_id, chosen = parse_reactions(raw)
                found[message_id] = chosen
        return found

    async def reactors(self, peer: Peer, message_id: int, date: int, emoji: str) -> list[int]:
        """Who chose this emoji, at most one page."""
        call = GetMessageReactionsList(
            peer=_wire(peer), message_id=message_id, date=date, emojy=emoji, page=1, limit=PAGE
        )
        answer = await self._read(call)
        try:
            return [raw.int(1) for raw in answer.subs(1)]
        except WireError:
            raise NoAnswer("unreadable answer") from None

    async def _users(self, ids: list[int]) -> list[tuple[int, PeerInfo]]:
        peers = [InfoPeer(id=i, type=ChatType.PRIVATE) for i in ids]
        users = []
        for raw in (await self._read(LoadUsers(peers=peers))).subs(1):
            with contextlib.suppress(WireError):
                users.append(parse_user(raw))
        return users

    async def download(self, media: Media, path: Path) -> None:
        try:
            async with asyncio.timeout(1800):
                await self._client.download_file(media.file_id, media.access_hash, destination=path)
        except BaleError:
            raise
        except _TRANSFER_ERRORS as error:
            raise NoAnswer(type(error).__name__) from None

    async def _read(self, call):
        try:
            return await self.session.call(call)
        except WireError:
            raise NoAnswer("unreadable answer") from None

    # ---- writing ----

    async def send(
        self,
        peer: Peer,
        chat_type: int,
        message_id: int,
        content: MessageContent,
        reply: tuple[int, int] | None = None,
    ) -> int:
        """Send one message and return its date. `reply` is the quoted message's id and date.

        Refused with `final` set means Bale rejected it. NoAnswer means it may have been
        delivered: look for `message_id` in history before sending again.
        """
        quoted = None
        if reply:
            quoted = InfoMessage(
                peer=_wire(peer), message_id=reply[0], date=IntValue(value=reply[1])
            )
        call = SendMessage(
            peer=_wire(peer),
            message_id=message_id,
            content=content,
            reply_to=quoted,
            chat=Chat(id=peer.id, type=ChatType(chat_type)),
        )
        date = (await self._read(call)).int(2)
        if not date:
            raise NoAnswer("Bale answered without a confirmation")
        return date

    async def upload(
        self, path: Path, name: str, mime: str, peer: Peer, chat_type: int, kind: str
    ) -> Media:
        """Store a file on Bale. Nobody sees it until a message refers to it."""
        source = FileInput(path, name=name, mime_type=mime)
        try:
            async with asyncio.timeout(1800):
                details = await self._client.upload_file(
                    source, peer.id, ChatType(chat_type), _SEND_TYPES[kind]
                )
        except BaleError:
            raise
        except _TRANSFER_ERRORS as error:
            raise NoAnswer(type(error).__name__) from None
        return Media(kind, details.file_id, details.access_hash, details.size, name, mime)

    async def mark_read(self, peer: Peer, until: int) -> None:
        await self._read(MessageRead(peer=_wire(peer), date=until))


def text_content(text: str) -> MessageContent:
    return MessageContent(text=TextMessage(value=text))


def media_content(
    media: Media, caption: str, width: int, height: int, seconds: int
) -> MessageContent:
    width, height, millis = width or 1000, height or 1000, seconds * 1000
    ext = {
        "photo": lambda: DocumentsExt(photo=PhotoExt(w=width, h=height)),
        "video": lambda: DocumentsExt(video=VideoExt(w=width, h=height, duration=millis)),
        "gif": lambda: DocumentsExt(gif=VideoExt(w=width, h=height, duration=millis)),
        "voice": lambda: DocumentsExt(voice=VoiceExt(duration=millis)),
        "audio": lambda: DocumentsExt(audio=AudioExt(duration=millis)),
    }.get(media.kind)
    return MessageContent(
        document=DocumentMessage(
            file_id=media.file_id,
            access_hash=media.access_hash,
            size=media.size,
            name=media.name,
            mime_type=media.mime,
            caption=MessageCaption(content=caption) if caption else None,
            ext=ext() if ext else None,
        )
    )


def _wire(peer: Peer) -> WirePeer:
    return WirePeer(type=peer.type, id=peer.id)
