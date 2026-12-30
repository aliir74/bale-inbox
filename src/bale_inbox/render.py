"""Everything the owner reads: panels, notes and the Telegram form of a Bale message."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from itertools import accumulate
from typing import Any

from .bale.models import GROUP, BaleMessage, Content, Media
from .store import Chip, Conversation, Outgoing, tidy_name
from .telegram import CAPTION_LIMIT, TEXT_LIMIT, utf16

Buttons = list[list[dict[str, str]]]

PANEL_VERSION = 3  # raise it when the panels change, so that chats already here get the new ones

NAMES = {
    "photo": "photo",
    "video": "video",
    "voice": "voice message",
    "gif": "GIF",
    "audio": "audio file",
    "sticker": "sticker",
    "file": "file",
}


@dataclass
class Rich:
    """Text with bold and quote entities. Telegram never parses the text itself."""

    text: str = ""
    entities: list[dict[str, Any]] = field(default_factory=list)

    def add(self, text: str, style: str | None = None) -> Rich:
        if style and text:
            self.entities.append({"type": style, "offset": utf16(self.text), "length": utf16(text)})
        self.text += text
        return self


def button(text: str, data: str) -> dict[str, str]:
    return {"text": text, "callback_data": data}


def topic_name(conversation: Conversation) -> str:
    return tidy_name(conversation.title)[:128] or "Unnamed Bale chat"


def topic_icon(conversation: Conversation) -> str:
    """One of Telegram's own topic icons. A picture as an icon needs Telegram Premium."""
    return "🗣" if conversation.peer_type == GROUP else "💬"


def panel(
    conversation: Conversation, confirming: bool = False, waiting: bool = False
) -> tuple[Rich, Buttons]:
    """`confirming` asks whether to delete the topic. `waiting` means its start is not settled."""

    def action(label: str, verb: str) -> dict[str, str]:
        return button(label, f"c:{conversation.id}:{conversation.nonce}:{verb}")

    name = topic_name(conversation)
    if confirming:
        text = Rich("Delete this topic and everything in it? Telegram cannot bring it back.\n\n")
        text.add(name, "bold").add(" stays on Bale with all its messages. ")
        if conversation.state == "excluded":
            text.add("It is excluded in the settings, so it is never synced.")
        else:
            text.add(
                "New ones are not copied here, and the bot does not ask again."
                " To sync the chat later, use /chats."
            )
        return text, [[action("Delete topic", "delete"), action("Keep it", "keep")]]
    if conversation.state == "pending":
        text = Rich("New message in " if conversation.peer_type == GROUP else "New message from ")
        text.add(name, "bold").add(
            " on Bale.\n\nSync this chat here? Its messages stay on Bale until you press Sync."
        )
        return text, [
            [action("Sync", "sync"), action("Ignore", "ignore")],
            [action("Ignore and delete topic", "remove")],
        ]
    if conversation.state == "enabled":
        text = Rich("Synced. What you send in this topic goes to ").add(name, "bold")
        text.add(" on Bale right away.")
        if waiting:
            text.add("\n\nNothing is copied yet. The bridge is waiting for Bale to tell its time.")
        elif conversation.hidden_before:  # synced again after Ignore
            at = datetime.fromtimestamp(conversation.hidden_before / 1000)
            text.add(f"\n\nMessages from before {at:%b %-d, %H:%M:%S} stay on Bale.")
        if conversation.read_done:
            at = datetime.fromtimestamp(conversation.read_done / 1000)
            text.add(f"\n\nMarked read on Bale up to {at:%b %-d, %H:%M}.")
        return text, [
            [action("Mark read on Bale", "read")],
            [action("Stop syncing", "ignore")],
            [action("Stop and delete topic", "remove")],
        ]
    if conversation.state == "excluded":
        text = Rich("Excluded in the settings. ").add(name, "bold").add(" is never synced.")
        return text, [[action("Delete topic", "remove")]]
    text = Rich("Ignored. New messages from ").add(name, "bold").add(" stay on Bale.")
    return text, [[action("Sync from now on", "sync")], [action("Delete topic", "remove")]]


def note(item: Outgoing) -> tuple[str, Buttons]:
    """The reply under an owner's message that is not simply sent."""

    def action(label: str, verb: str) -> dict[str, str]:
        return button(label, f"o:{item.id}:{verb}")

    status = item.show.split(":")[0]
    if status == "waiting":
        if item.first_attempt is None:
            text = "⏳ Not sent yet. It goes out when Bale is reachable."
            return text, [[action("Cancel", "cancel")]]
        return "⏳ Not sent yet. Trying again.", []
    if status == "checking":
        return "⏳ Bale did not confirm this message. Checking before any retry.", []
    if status == "failed":
        text = f"❌ Not sent. {item.error}"
        return text, [[action("Try again", "retry"), action("Dismiss", "cancel")]]
    if status == "unsure":
        return f"⚠️ {item.error}", []
    return f"❌ Not sent. {item.error}", []


def reaction_buttons(chips: list[Chip]) -> Buttons:
    """Reactions under a copy. Telegram gives a bot one reaction, without a name, so buttons it is."""
    labels = [f"{chip.emoji} {_who(chip, 3)}" for chip in chips]
    width = 2 if all(len(label) <= 18 for label in labels) else 1
    row = [button(label, f"r:{chip.emoji}") for label, chip in zip(labels, chips, strict=True)]
    return [row[at : at + width] for at in range(0, len(row), width)]


def reaction_text(chips: list[Chip], limit: int = TEXT_LIMIT) -> str:
    """Name as many people as fit."""
    for most in range(max((len(chip.names) for chip in chips), default=0), 0, -1):
        text = "\n".join(f"{chip.emoji} {_who(chip, most)}" for chip in chips)
        if utf16(text) <= limit:
            return text
    return _cut("\n".join(f"{chip.emoji} {chip.count}" for chip in chips), limit)


def _who(chip: Chip, most: int) -> str:
    names = [name if len(name) <= 20 else name[:19] + "…" for name in chip.names[:most]]
    if (more := chip.count - len(names)) > 0:
        names.append(f"+{more}" if names else str(more))
    return ", ".join(names)


@dataclass
class Copy:
    """How one Bale message appears in Telegram."""

    head: Rich  # label and quote, shown before the body
    body: str
    media: Media | None
    silent: bool


def bale_message(
    conversation: Conversation,
    message: BaleMessage,
    me: int,
    name: str,
    quote_known: bool,
    late: bool = False,
) -> Copy:
    """`late` adds the time it was written, because Telegram shows only when the copy came."""
    head = Rich()
    content = message.content
    if message.sender_id == me:
        head.add("You, from Bale", "bold")
    elif conversation.peer_type == GROUP:
        head.add(name, "bold")
    if late:
        at = datetime.fromtimestamp(message.date / 1000)
        head.add(" · " if head.text else "").add(f"{at:%b %-d, %H:%M}", "italic")
    if head.text:
        head.add("\n")
    if content.kind == "empty" and message.quote:  # Bale's form of a forwarded message
        head.add("Forwarded", "italic").add("\n")
        content = message.quote.content
    elif message.quote and not quote_known:
        head.add(_summary(message.quote.content), "blockquote").add("\n")
    body = content.text
    if content.kind in ("empty", "unsupported"):
        body = "[This type of message can only be seen in Bale]"
    elif not content.media and not body.strip():
        body = "[Blank message]"
    return Copy(head, body, content.media, message.sender_id == me)


def _summary(content: Content) -> str:
    if content.kind == "empty":  # the store keeps no quote from the time a chat was ignored
        return "[A message that is only on Bale]"
    text = " ".join(content.text.split())
    if len(text) > 120:
        text = text[:120] + "…"
    if content.media:
        label = f"[{NAMES[content.media.kind]}]"
        return f"{label} {text}".strip()
    return text or "[message]"


def caption_fits(copy: Copy) -> bool:
    return utf16(copy.head.text + copy.body) <= CAPTION_LIMIT


def text_parts(head: Rich, body: str) -> list[tuple[Rich, int]]:
    """Split at Telegram's limit. Each part comes with the length of `body` it reaches.

    Joined together, the parts are the original, except for blank space at the end that would
    need a message of its own. Telegram refuses blank messages.
    """
    parts: list[tuple[Rich, int]] = []
    current = Rich(head.text, list(head.entities))
    done = 0
    while done < len(body):
        chunk = body[done:]
        if chunk.strip() or not parts:
            chunk = _cut(chunk, TEXT_LIMIT - utf16(current.text))
        done += len(chunk)
        if parts and not chunk.strip():
            parts[-1] = (parts[-1][0], done)
        else:
            parts.append((current.add(chunk), done))
            current = Rich()
    return parts or [(current, 0)]


def _cut(text: str, room: int) -> str:
    if utf16(text) <= room:
        return text
    lengths = accumulate(2 if ord(char) > 0xFFFF else 1 for char in text)
    end = sum(length <= room for length in lengths)
    for mark in ("\n", " "):
        at = text.rfind(mark, end // 2, end)
        if at > 0:
            return text[: at + 1]
    return text[:end]
