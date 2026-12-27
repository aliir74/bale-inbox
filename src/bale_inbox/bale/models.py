"""What the bridge knows about Bale, parsed from raw wire messages.

Field numbers come from aiobale's models at the pinned commit.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import NamedTuple

from .wire import Message, WireError

USER, GROUP = 1, 2  # peer types
CHAT_PRIVATE, CHAT_GROUP, CHAT_CHANNEL, CHAT_BOT, CHAT_SUPERGROUP = 1, 2, 3, 4, 5


class Peer(NamedTuple):
    """A chat's identity. Users and groups have separate id spaces, so the type is part of it."""

    type: int
    id: int


@dataclass(frozen=True, slots=True)
class Media:
    kind: str  # photo, video, voice, gif, audio, sticker or file
    file_id: int
    access_hash: int
    size: int = 0
    name: str = ""
    mime: str = ""


@dataclass(frozen=True, slots=True)
class Content:
    kind: str  # text, media, service, empty or unsupported
    text: str = ""
    media: Media | None = None


@dataclass(frozen=True, slots=True)
class Quote:
    message_id: int
    sender_id: int
    date: int
    content: Content


@dataclass(frozen=True, slots=True)
class BaleMessage:
    id: int
    sender_id: int
    date: int  # milliseconds, assigned by Bale
    content: Content
    quote: Quote | None = None


@dataclass(frozen=True, slots=True)
class Hint:
    """A push that says a chat changed. Its content is never used, only where to look."""

    peer: Peer
    message_id: int
    date: int
    sender_id: int | None  # None when Bale only confirms one of the owner's own messages
    service: bool = False


class Reaction(NamedTuple):
    """One emoji under a message. Bale leaves out who chose it, so that is a separate request."""

    emoji: str
    count: int


@dataclass(frozen=True, slots=True)
class Dialog:
    peer: Peer
    message_id: int
    date: int
    sort_date: int
    sender_id: int
    service: bool


@dataclass(frozen=True, slots=True)
class PeerInfo:
    title: str
    chat_type: int
    excluded: str | None = None  # why this chat is never offered


def parse_peer(message: Message | None) -> Peer:
    return Peer(message.int(1), message.int(2)) if message else Peer(0, 0)


_MEDIA_KINDS = {1: "photo", 2: "video", 3: "voice", 4: "gif", 5: "audio"}


def parse_content(message: Message | None) -> Content:
    if message is None:
        return Content("empty")
    if text := message.sub(15):
        return Content("text", text.text(1))
    if document := message.sub(4):
        ext = document.sub(7)
        kind = next(
            (_MEDIA_KINDS[n] for n in (ext.numbers if ext else []) if n in _MEDIA_KINDS), "file"
        )
        caption = document.sub(8)
        media = Media(
            kind=kind,
            file_id=document.int(1),
            access_hash=document.int(2),
            size=document.loose_int(3),
            name=document.loose_text(4),
            mime=document.loose_text(5),
        )
        return Content("media", caption.text(1) if caption else "", media)
    if (sticker := message.sub(12)) and (media := _sticker(sticker)):
        return Content("media", "", media)
    if template := message.sub(13):  # a bot's message with buttons, seen in groups
        return parse_content(template.sub(1))
    if message.has(11):
        return Content("service")
    others = [n for n in message.numbers if n != 5]
    return Content("unsupported" if others else "empty")


def _sticker(message: Message) -> Media | None:
    """aiobale does not know stickers. These numbers were read from live messages."""
    for number in (3, 4):  # the image in 512 and in 256 pixels, as WebP or PNG
        image = message.sub(number)
        file = image.sub(1) if image else None
        if image and file and file.int(1):
            return Media("sticker", file.int(1), file.int(2), image.loose_int(4))
    return None


def parse_message(message: Message) -> BaleMessage:
    """One entry of a history response."""
    try:
        content = parse_content(message.sub(4))
    except WireError:
        content = Content("unsupported")
    quote = None
    try:
        if raw := message.sub(8):
            quote = Quote(raw.loose_int(1), raw.int(3), raw.loose_int(4), parse_content(raw.sub(5)))
    except WireError:
        pass
    return BaleMessage(message.int(2), message.int(1), message.int(3), content, quote)


def parse_dialog(message: Message) -> Dialog:
    try:
        service = parse_content(message.sub(7)).kind == "service"
    except WireError:
        service = False
    date = message.int(6) or message.int(3)
    return Dialog(
        peer=parse_peer(message.sub(1)),
        message_id=message.int(5),
        date=date,
        sort_date=message.int(3) or date,
        sender_id=message.int(4),
        service=service,
    )


def parse_update(message: Message) -> Hint | None:
    """A pushed update, reduced to a hint. Other update types are ignored."""
    if new := message.sub(55):
        content = new.sub(5)
        return Hint(
            peer=_update_peer(new.sub(1)),
            message_id=new.int(4),
            date=new.int(3),
            sender_id=new.int(2),
            service=bool(content and content.has(11)),
        )
    if own := message.sub(4):  # sent by this account on another device
        return Hint(parse_peer(own.sub(1)), own.int(2), own.loose_int(3), None)
    return None


def parse_reacted(message: Message) -> int | None:
    """The message whose reactions changed, from a pushed update.

    aiobale does not know this update. These numbers were read from live pushes.
    """
    changed = message.sub(9)
    return changed.int(2) if changed else None


def parse_reactions(message: Message) -> tuple[int, list[Reaction]]:
    """A message's id and its reactions, in an order that does not depend on Bale's."""
    found = []
    for raw in message.subs(3):
        if (emoji := raw.text(2)) and (count := raw.loose_int(3)) > 0:
            found.append(Reaction(emoji, count))
    return message.int(1), sorted(found, key=lambda r: (-r.count, r.emoji))


def _update_peer(message: Message | None) -> Peer:
    """Pushes may carry the finer chat type. Reduce it to the peer type the API uses."""
    peer = parse_peer(message)
    if peer.type in (CHAT_PRIVATE, CHAT_BOT):
        return Peer(USER, peer.id)
    if peer.type in (CHAT_GROUP, CHAT_CHANNEL, CHAT_SUPERGROUP):
        return Peer(GROUP, peer.id)
    return peer


def parse_user(message: Message) -> tuple[int, PeerInfo]:
    title = message.loose_text(4) or message.loose_text(3)
    extra = message.sub(20)
    kind = extra.int(1) if extra else 0
    excluded = None
    if message.loose_int(7) or kind == CHAT_BOT:
        excluded = "bot"
    elif message.loose_int(16):
        excluded = "deleted account"
    elif kind not in (0, CHAT_PRIVATE):
        excluded = "service account"
    elif extra and extra.loose_int(2):  # the blue badge marks official accounts
        excluded = "service account"
    return message.int(1), PeerInfo(title, CHAT_PRIVATE, excluded)


def parse_group(message: Message) -> PeerInfo:
    extra = message.sub(18)
    kind = extra.int(1) if extra else 0
    group_type = message.loose_int(7)  # 0 group, 1 channel, 2 supergroup
    if group_type == 1 or kind == CHAT_CHANNEL:
        return PeerInfo(message.loose_text(3), CHAT_CHANNEL, "channel")
    supergroup = group_type == 2 or kind == CHAT_SUPERGROUP
    return PeerInfo(message.loose_text(3), CHAT_SUPERGROUP if supergroup else CHAT_GROUP)
