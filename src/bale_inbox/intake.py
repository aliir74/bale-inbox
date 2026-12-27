"""Decide what each Telegram update may do.

Nothing here talks to the network. An update is checked, recorded in the same transaction as
the polling offset, and turned into actions for the bridge. That makes every update count
exactly once, even if the process dies halfway.
"""

from __future__ import annotations

import logging
from typing import Any, NamedTuple

from . import render
from .bale.client import new_message_id
from .log import describe
from .store import Conversation, Store
from .telegram import ANSWER_LIMIT, DOWNLOAD_LIMIT

log = logging.getLogger(__name__)

HELP = (
    "Each Bale chat has its own topic here. Press Sync in a topic to copy that chat, and "
    "write in the topic to answer. Use Telegram's Reply to quote a message.\n\n"
    "/chats lists your chats and lets you change a choice\n"
    "/status shows the connection and the queues\n\n"
    "Inside a topic:\n"
    "/sync starts syncing\n"
    "/ignore stops it\n"
    "/delete stops it and deletes the topic\n"
    "/read marks the chat read on Bale"
)
STALE = "This button is out of date."
EXPIRED = "This button expired. Use the new one."
COMMAND = "Messages that start with / are commands and stay here."

# Telegram's own notices. They are not something the owner tried to send.
_SERVICE = frozenset(
    {
        "forum_topic_created", "forum_topic_edited", "forum_topic_closed",
        "forum_topic_reopened", "general_forum_topic_hidden", "general_forum_topic_unhidden",
        "pinned_message", "write_access_allowed", "message_auto_delete_timer_changed",
        "chat_background_set", "connected_website",
    }
)  # fmt: skip


class Action(NamedTuple):
    kind: str
    args: tuple[Any, ...] = ()


class _Rejected(Exception):
    """The message cannot be sent exactly as written. Carries the reason for the owner."""


class Intake:
    def __init__(self, store: Store, owner: int) -> None:
        self._store, self._owner = store, owner

    def handle(self, update: dict[str, Any], online: bool) -> list[Action]:
        offset = int(update["update_id"]) + 1
        try:
            with self._store.transaction():
                actions = self._route(update, online)
                self._store.set("offset", offset)
                return actions
        except Exception as error:
            # One bad update must neither block the queue nor vanish without a word.
            log.error("Could not process a Telegram update: %s", describe(error))
        self._store.set("offset", offset)
        try:
            message = update.get("message")
            if isinstance(message, dict) and self._from_owner(message):
                return self._reject(message, "The bridge could not read this message.")
        except Exception as error:
            log.error("Could not answer a broken Telegram update: %s", describe(error))
        return []

    def _route(self, update: dict[str, Any], online: bool) -> list[Action]:
        if message := update.get("message"):
            return self._message(message, online) if self._from_owner(message) else []
        if message := update.get("edited_message"):
            return self._edited(message) if self._from_owner(message) else []
        if query := update.get("callback_query"):
            return self._callback(query)
        return []

    def _from_owner(self, message: dict[str, Any], sender: dict[str, Any] | None = None) -> bool:
        """Only the owner, only in the private chat with this bot."""
        sender = sender or message.get("from") or {}
        chat = message.get("chat") or {}
        return (
            sender.get("id") == self._owner
            and not sender.get("is_bot")
            and chat.get("id") == self._owner
            and chat.get("type") == "private"
            # Chats of a connected business account can share the private chat's id.
            and not message.get("business_connection_id")
            and not message.get("guest_query_id")
        )

    # ---- messages ----

    def _message(self, message: dict[str, Any], online: bool) -> list[Action]:
        if _SERVICE & message.keys():
            return []
        text = message.get("text") or ""
        if text.startswith("/"):
            return self._command(message, text)
        topic = _topic(message)
        if topic is None:
            return self._reject(message, "Write in a chat's topic. This area is for commands only.")
        conversation = self._store.by_topic(topic)
        if conversation is None:
            return self._reject(message, "This topic is not linked to a Bale chat.")
        if conversation.state != "enabled":
            return self._reject(message, "Press Sync in this topic first.")
        try:
            body, file = _draft(message)
            reply = self._reply(message, conversation.id)
        except _Rejected as error:
            return self._reject(message, str(error))
        outbox_id = self._store.enqueue(
            conversation, message["message_id"], new_message_id(), body, file, reply,
            "seen" if online else "waiting",
        )  # fmt: skip
        return [Action("send", (conversation.id,)), Action("status", (outbox_id, online))]

    def _reply(self, message: dict[str, Any], conversation_id: int) -> int | None:
        """The quoted Telegram message. A quote that cannot be carried over stops the send."""
        if message.get("external_reply") or message.get("reply_to_story"):
            raise _Rejected("You can only reply to a message from this same topic.")
        target = message.get("reply_to_message")
        # In a topic, a plain message can point at the notice that opened the topic.
        if (
            not target
            or "forum_topic_created" in target
            or target.get("message_id") == message.get("message_thread_id")
        ):
            return None
        telegram_id = target["message_id"]
        if self._store.bale_reference(conversation_id, telegram_id):
            return telegram_id
        earlier = self._store.outgoing_by_telegram(telegram_id)
        if (
            earlier
            and earlier.conversation_id == conversation_id
            and earlier.state in ("queued", "sending", "uncertain")
        ):
            return telegram_id  # resolved when its turn comes, after the quoted one is sent
        raise _Rejected("The message you replied to is not on Bale. Send it without Reply.")

    def _reject(self, message: dict[str, Any], reason: str) -> list[Action]:
        outbox_id = self._store.reject(message["message_id"], _topic(message), reason)
        return [Action("status", (outbox_id, False))]

    def _edited(self, message: dict[str, Any]) -> list[Action]:
        """An edit never sends anything. It can only correct a message still waiting here."""
        item = self._store.outgoing_by_telegram(message["message_id"])
        if item is None or item.state in ("rejected", "cancelled"):
            return []
        if item.state == "failed":
            reason = "You edited it after it failed. Send it again as a new message."
            self._store.cancel(item.id, reason)
            return [Action("status", (item.id, False))]
        if item.state == "queued" and item.first_attempt is None:
            try:
                body, file = _draft(message)
            except _Rejected as error:
                self._store.cancel(item.id, str(error))
                return [Action("status", (item.id, False))]
            self._store.edit_queued(item.id, body, file)
            return []
        text = "Edits are not synced. Bale has the original message."
        return [Action("say", (text, item.topic_id, item.telegram_id))]

    # ---- commands ----

    def _command(self, message: dict[str, Any], text: str) -> list[Action]:
        name = text.split()[0][1:].split("@")[0].lower()
        topic, message_id = _topic(message), message["message_id"]
        if name in ("start", "help"):
            return [Action("say", (HELP, topic, None))]
        if name == "status":
            return [Action("report", (topic,))]
        if name == "chats":
            self._store.set("list_page", 0)
            return [Action("chats", (topic,))]
        conversation = self._store.by_topic(topic) if topic is not None else None
        if name in ("sync", "ignore", "read", "delete"):
            if conversation is None:
                return [Action("say", ("Use this command in a chat's topic.", topic, message_id))]
            if name == "delete":  # a tap in the command menu sends it, so ask first
                self._store.ask_delete(conversation.id, below=True)
                moved = [Action("moved", (conversation.panel_id,))] if conversation.panel_id else []
                return [*moved, Action("panel", (conversation.id,))]
            answer, actions = self._decide(conversation.id, name)
            return [*actions, Action("say", (answer, topic, message_id))]
        return self._reject(message, COMMAND)

    def _decide(self, conversation_id: int, verb: str) -> tuple[str, list[Action]]:
        key = (conversation_id,)
        conversation = self._store.conversation(conversation_id)
        if conversation and conversation.state == "excluded":
            return "This chat is excluded in the settings.", []
        if verb == "sync":
            if self._store.enable(conversation_id):
                return "Syncing this chat.", [Action("panel", key), Action("sync", key)]
            return "This chat is already synced.", []
        if verb == "ignore":
            if self._store.ignore(conversation_id):
                actions = [Action("panel", key), Action("statuses"), Action("send", key)]
                return "This chat stays on Bale.", actions
            return "This chat is already ignored.", []
        if self._store.want_read(conversation_id):
            return "Marking this chat read on Bale.", [Action("read", key)]
        return "There is nothing to mark as read.", []

    # ---- buttons ----

    def _callback(self, query: dict[str, Any]) -> list[Action]:
        message = query.get("message")
        if not isinstance(message, dict) or not self._from_owner(message, query.get("from")):
            return []
        answer, actions = STALE, []
        parts = str(query.get("data") or "").split(":")
        if len(parts) == 4 and parts[0] == "c":
            answer, actions = self._chat_button(message, int(parts[1]), parts[2], parts[3])
        elif len(parts) == 2 and parts[0] == "l":
            answer, actions = self._page_button(message, int(parts[1]))
        elif len(parts) == 3 and parts[0] == "o":
            answer, actions = self._message_button(message, int(parts[1]), parts[2])
        elif len(parts) == 2 and parts[0] == "r":  # a reaction under a copy: say who reacted
            chips = self._store.reactions_at(message["message_id"])
            chosen = [chip for chip in chips if chip.emoji == parts[1]]
            answer = render.reaction_text(chosen, ANSWER_LIMIT) or STALE
        return [*actions, Action("answer", (query["id"], answer))]

    def _chat_button(
        self, message: dict[str, Any], conversation_id: int, nonce: str, verb: str
    ) -> tuple[str, list[Action]]:
        """Valid only on the current panel or list, with the nonce of the current decision."""
        conversation = self._store.conversation(conversation_id)
        if not conversation or verb not in ("sync", "ignore", "read", "remove", "delete", "keep"):
            return STALE, []
        message_id = message["message_id"]
        on_panel = message_id == conversation.panel_id
        on_list = str(message_id) == self._store.get("list_id")
        refresh = [Action("panel", (conversation_id,))] if on_panel else []
        if on_list:
            refresh = [Action("refresh_chats")]
        if not (on_panel or on_list) or nonce != conversation.nonce:
            return STALE, refresh
        if (
            on_panel
            and message.get("message_thread_id", conversation.topic_id) != conversation.topic_id
        ):
            return STALE, []
        if not message.get("date"):  # Telegram can no longer show us this message
            if on_panel:
                self._store.renew_panel(conversation_id)
            return EXPIRED, refresh
        if verb in ("remove", "delete", "keep"):
            return self._delete_button(conversation, verb) if on_panel else (STALE, refresh)
        answer, actions = self._decide(conversation_id, verb)
        return answer, actions + (refresh if on_list else [])

    def _page_button(self, message: dict[str, Any], page: int) -> tuple[str, list[Action]]:
        """Turn the page of the chat list."""
        if str(message["message_id"]) != self._store.get("list_id"):
            return STALE, []
        self._store.set("list_page", page)
        return "" if message.get("date") else EXPIRED, [Action("refresh_chats")]

    def _delete_button(self, conversation: Conversation, verb: str) -> tuple[str, list[Action]]:
        panel = Action("panel", (conversation.id,))
        if verb == "remove":
            self._store.ask_delete(conversation.id)
            return "", [panel]
        if not self._store.confirming(conversation):
            return STALE, [panel]
        if verb == "keep":
            self._store.keep_topic(conversation.id)
            return "Nothing was deleted.", [panel]
        if not self._store.delete_topic(conversation.id):
            return "A message is still on its way to Bale. Try again in a minute.", []
        return "Deleting this topic. The chat stays on Bale.", [
            Action("delete_topic", (conversation.topic_id,))
        ]

    def _message_button(
        self, message: dict[str, Any], outbox_id: int, verb: str
    ) -> tuple[str, list[Action]]:
        item = self._store.outgoing(outbox_id)
        if (
            not item
            or item.note_id != message["message_id"]
            or message.get("message_thread_id", item.topic_id) != item.topic_id
        ):
            return STALE, []
        status = Action("status", (outbox_id, False))
        if not message.get("date"):
            self._store.renew_note(outbox_id)
            return EXPIRED, [status]
        if verb == "retry" and self._store.retry(outbox_id):
            return "Trying again.", [status, Action("send", (item.conversation_id,))]
        if verb == "cancel" and self._store.cancel(outbox_id, "You cancelled it."):
            return "Cancelled.", [status]
        return STALE, [status]


# Telegram also fills "document" for a GIF, so the more specific types come first.
_FILES = (
    ("animation", "gif", "animation.mp4", "video/mp4"),
    ("video", "video", "video.mp4", "video/mp4"),
    ("video_note", "video", "video.mp4", "video/mp4"),
    ("voice", "voice", "voice.ogg", "audio/ogg"),
    ("audio", "audio", "audio.mp3", "audio/mpeg"),
    ("document", "file", "file", "application/octet-stream"),
)


def _topic(message: dict[str, Any]) -> int | None:
    return message.get("message_thread_id") if message.get("is_topic_message") else None


def _draft(message: dict[str, Any]) -> tuple[str, dict[str, Any] | None]:
    """The text and file to send, or _Rejected if Bale cannot carry the message unchanged."""
    entities = message.get("entities") or message.get("caption_entities") or []
    if any(e.get("type") == "text_link" for e in entities):
        raise _Rejected("It has a link hidden behind text. Paste the address itself.")
    text = message.get("text") or message.get("caption") or ""
    if text.startswith("/"):  # in a caption, or because an edit put it there
        raise _Rejected(COMMAND)
    if "text" in message:
        return text, None
    found = next((entry for entry in _FILES if message.get(entry[0])), None)
    if found:
        field, kind, name, mime = found
        source = message[field]
    elif message.get("photo"):
        source = max(message["photo"], key=lambda size: size["width"] * size["height"])
        kind, name, mime = "photo", "photo.jpg", "image/jpeg"
    else:
        raise _Rejected("Only text, photos, videos, audio and files can go to Bale.")
    if source.get("file_size", 0) > DOWNLOAD_LIMIT:
        raise _Rejected("Telegram bots cannot fetch files over 20 MB. Send it from Bale.")
    return text, {
        "kind": kind,
        "file_id": source["file_id"],
        "name": source.get("file_name") or name,
        "mime": source.get("mime_type") or mime,
        "width": source.get("width") or source.get("length") or 0,
        "height": source.get("height") or source.get("length") or 0,
        "seconds": source.get("duration") or 0,
    }
