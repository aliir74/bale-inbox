"""Moves messages between Bale and Telegram.

Pushes from Bale only say that a chat changed. Content always comes from history, read from a
stored position. Live messages, a reconnect after an outage, the first catch-up after Sync and
the owner's own messages from another device therefore all take the same path.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections.abc import Coroutine
from pathlib import Path
from typing import Any

from . import render
from .bale.client import BaleUser, TooLong, media_content, text_content
from .bale.models import GROUP, USER, Dialog, Hint, Media, Peer, PeerInfo
from .bale.session import NoAnswer, NotConnected, Refused
from .intake import Action, Intake
from .lanes import Lanes
from .log import describe
from .store import Conversation, Outgoing, Queued, Store, now_ms
from .telegram import (
    PHOTO_LIMIT,
    UPLOAD_LIMIT,
    Telegram,
    TelegramError,
    TelegramUnavailable,
    TopicGone,
)

log = logging.getLogger(__name__)

MAX_TRIES = 8
PAUSE = 5.0  # seconds before trying again when Telegram or Bale does not answer
CLOCK_MARGIN = 10 * 60_000  # tolerated clock difference when looking for a sent message


class _Later(Exception):
    """Stop this lane for now. `delay` is None if an event will start it again."""

    def __init__(self, delay: float | None = None) -> None:
        self.delay = delay


def _backoff(tries: int) -> float:
    return min(2.0 ** (tries + 1), 300.0)


class Bridge:
    def __init__(
        self,
        store: Store,
        bale: BaleUser,
        telegram: Telegram,
        media_dir: Path,
        *,
        catch_up: int = 500,
        sweep_seconds: float = 300,
        excluded_users: frozenset[int] = frozenset(),
        status_delay: float = 0.7,
        poll_wait: int = 50,
    ) -> None:
        self.store, self.bale, self.telegram = store, bale, telegram
        self.intake = Intake(store, telegram.owner)
        self._media_dir = media_dir
        self._catch_up, self._sweep_seconds = catch_up, sweep_seconds
        self._excluded_users = excluded_users
        self._status_delay, self._poll_wait = status_delay, poll_wait
        self.panels = Lanes("panel", self._panel, max_backoff=1800)
        self.syncs = Lanes("sync", self._sync, parallel=4)
        self.deliveries = Lanes("deliver", self._deliver)
        self.sends = Lanes("send", self._send)
        self.reads = Lanes("read", self._read)
        self.statuses = Lanes("status", self._status, parallel=4)
        self.sweeps = Lanes("sweep", self._sweep, parallel=1)
        self._lanes = (
            self.panels, self.syncs, self.deliveries, self.sends,
            self.reads, self.statuses, self.sweeps,
        )  # fmt: skip
        self._expected: dict[int, dict[int, int]] = {}  # announced ids not yet in history
        self._tasks: set[asyncio.Task[None]] = set()
        self._told_rejected = False

    async def run(self) -> None:
        self._media_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        for pattern in ("in-*", "out-*"):  # only this bridge's own unfinished transfers
            for leftover in self._media_dir.glob(pattern):
                leftover.unlink()
        self.store.recover()
        self.store.tidy()
        self.store.baseline()
        self.bale.on_hint = self._hint
        self.bale.on_online = self._resume
        self.bale.on_rejected = self._rejected
        self._resume()
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(self.bale.run())
                group.create_task(self._poll())
                group.create_task(self._sweep_timer())
        finally:
            for lanes in self._lanes:
                await lanes.close()
            for task in self._tasks:
                task.cancel()

    def _resume(self) -> None:
        """Start every lane that has work, at launch and after each reconnect."""
        if self.bale.online:
            self._told_rejected = False
            self.sweeps.kick(0)
        for conversation in self.store.conversations("new", "pending", "enabled", "ignored"):
            if conversation.state == "new" or conversation.panel_shown != conversation.panel_rev:
                self.panels.kick(conversation.id)
            if conversation.dirty:
                self.syncs.kick(conversation.id)
            if conversation.read_wanted:
                self.reads.kick(conversation.id)
        for conversation_id in self.store.conversations_to_deliver():
            self.deliveries.kick(conversation_id)
        for conversation_id in self.store.conversations_to_send():
            self.sends.kick(conversation_id)
        self._show_statuses()

    def _show_statuses(self) -> None:
        for outbox_id in self.store.statuses_to_show():
            self.statuses.kick(outbox_id)

    def _rejected(self) -> None:
        if not self._told_rejected:
            self._told_rejected = True
            text = "Bale refused the saved login. Run bale-inbox login on the Mac, then restart."
            self._spawn(self._say(text, None, None))

    def _spawn(self, work: Coroutine[Any, Any, None]) -> None:
        async def guarded() -> None:
            try:
                await work
            except TelegramError as error:
                log.warning("A Telegram notice was not delivered (%d)", error.code)
            except Exception as error:
                log.error("Background task failed: %s", describe(error))

        task = asyncio.create_task(guarded())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # ---- Telegram updates ----

    async def _poll(self) -> None:
        failures = 0
        while True:
            offset = self.store.get("offset")
            try:
                updates = await self.telegram.updates(
                    int(offset) if offset else None, self._poll_wait
                )
                failures = 0
            except TelegramError as error:
                if error.code in (401, 404):
                    raise  # a wrong token never starts working
                failures += 1
                log.warning("Telegram polling failed (%d)", error.code)
                await asyncio.sleep(min(2.0**failures, 60))
                continue
            for update in updates:
                for action in self.intake.handle(update, self.bale.online):
                    self._act(action)

    def _act(self, action: Action) -> None:
        kind, args = action
        if kind == "send":
            self.sends.kick(args[0])
        elif kind == "status":
            # A short pause, so a message sent at once shows only its final mark.
            self.statuses.kick(args[0], self._status_delay if args[1] else 0)
        elif kind == "statuses":
            self._show_statuses()
        elif kind == "panel":
            self.panels.kick(args[0])
        elif kind == "sync":
            self.syncs.kick(args[0])
        elif kind == "read":
            self.reads.kick(args[0])
        elif kind == "answer":
            self._spawn(self.telegram.answer(*args))
        elif kind == "say":
            self._spawn(self._say(*args))
        elif kind == "chats":
            self._spawn(self._send_chats(args[0]))
        elif kind == "refresh_chats":
            self._spawn(self._refresh_chats())
        elif kind == "report":
            self._spawn(self._say(self._report(), args[0], None))

    async def _say(self, text: str, topic: int | None, reply_to: int | None) -> None:
        await self.telegram.send_text(text, topic, reply_to=reply_to, silent=True)

    def _report(self) -> str:
        counts = self.store.counts()
        lines = [
            "Bale: connected" if self.bale.online else "Bale: not reachable, retrying",
            f"Synced chats: {counts.get('enabled', 0)}",
            f"Waiting for your choice: {counts.get('pending', 0) + counts.get('new', 0)}",
            f"Ignored: {counts.get('ignored', 0)}",
            f"Never offered (bots, services, channels): {counts.get('excluded', 0)}",
            f"Messages on the way to Bale: {counts['to_bale']}",
            f"Messages on the way here: {counts['to_telegram']}",
            f"Failed sends: {counts['failed']}",
        ]
        return "\n".join(lines)

    def _chats(self) -> tuple[str, render.Buttons]:
        chats = self.store.conversations("pending", "enabled", "ignored")
        if not chats:
            return "No chats yet. A topic appears when someone writes to you on Bale.", []
        shown = chats[:40]
        lines, buttons = [], []
        for chat in shown:
            name = render.topic_name(chat)
            mark = {"enabled": "✅", "ignored": "🔕", "pending": "❔"}[chat.state]
            lines.append(f"{mark} {name[:60]}")
            verb = "ignore" if chat.state == "enabled" else "sync"
            label = ("Stop: " if verb == "ignore" else "Sync: ") + name[:40]
            buttons.append([render.button(label, f"c:{chat.id}:{chat.nonce}:{verb}")])
        if len(chats) > len(shown):
            lines.append(f"and {len(chats) - len(shown)} more, each in its own topic")
        return "✅ synced   🔕 ignored   ❔ waiting for you\n\n" + "\n".join(lines), buttons

    async def _send_chats(self, topic: int | None) -> None:
        text, buttons = self._chats()
        self.store.set("list_id", await self.telegram.send_text(text, topic, buttons=buttons))

    async def _refresh_chats(self) -> None:
        if list_id := self.store.get("list_id"):
            text, buttons = self._chats()
            await self.telegram.edit_text(int(list_id), text, buttons=buttons)

    # ---- finding chats and messages ----

    def _hint(self, hint: Hint) -> None:
        if hint.peer == (USER, self.bale.me) or hint.peer.type not in (USER, GROUP):
            return
        conversation = self.store.by_peer(hint.peer)
        if conversation is None or conversation.state == "quiet":
            baseline = self.store.baseline()
            incoming = hint.sender_id not in (None, self.bale.me) and not hint.service
            if incoming and hint.date > baseline:
                # Start from the baseline, not from this message: a chat with no record yet
                # may have earlier unseen messages from an outage.
                found = self.store.discover(hint.peer, baseline + 1, incoming=True)
                self.panels.kick(found.id)
            return
        self.store.hear(conversation.id, hint.date)
        if conversation.state == "new":
            self.panels.kick(conversation.id)
        elif conversation.state == "enabled":
            if not self.store.knows(conversation.id, hint.message_id):
                self._expected.setdefault(conversation.id, {}).setdefault(hint.message_id, 0)
                self.store.mark_dirty(conversation.id)
                self.syncs.kick(conversation.id)

    async def _sweep_timer(self) -> None:
        while True:
            await asyncio.sleep(self._sweep_seconds)
            self.store.tidy()
            self.sweeps.kick(0)

    async def _sweep(self, _: int) -> float | None:
        """Compare the chat list with what is stored, to catch anything no push announced."""
        if not self.bale.online:
            return None
        baseline = self.store.baseline()
        through = max(int(self.store.get("swept") or 0), baseline)
        newest, before, seen = through, -1, set()
        try:
            for _page in range(20):
                page = await self.bale.dialogs(before)
                fresh = [d for d in page if d.peer not in seen]
                if not fresh:
                    break
                for dialog in fresh:
                    seen.add(dialog.peer)
                    newest = max(newest, dialog.date)
                    await self._consider(dialog, baseline)
                # Pinned chats come first whatever their date, so look at the last one only.
                if fresh[-1].sort_date <= through:
                    break
                before = fresh[-1].sort_date
        except NotConnected:
            return None
        except (NoAnswer, Refused):
            return 30
        self.store.set("swept", newest)
        return None

    async def _consider(self, dialog: Dialog, baseline: int) -> None:
        peer = dialog.peer
        if peer == (USER, self.bale.me) or peer.type not in (USER, GROUP):
            return
        conversation = self.store.by_peer(peer)
        if conversation:
            self.store.hear(conversation.id, dialog.date)
        if conversation and conversation.state == "enabled":
            if dialog.date >= conversation.since and not self.store.knows(
                conversation.id, dialog.message_id
            ):
                self.store.mark_dirty(conversation.id)
                self.syncs.kick(conversation.id)
            return
        if conversation and conversation.state != "quiet":
            if conversation.state == "new":
                self.panels.kick(conversation.id)
            return
        start = conversation.since if conversation else baseline + 1
        if dialog.date < start or (conversation and dialog.date == start):
            return
        incoming = dialog.sender_id != self.bale.me and not dialog.service
        if not incoming:
            # The newest message is the owner's own. Someone may have written before it.
            messages, _ = await self.bale.messages_since(peer, start, 200)
            incoming = any(
                m.sender_id != self.bale.me and m.content.kind != "service" for m in messages
            )
        found = self.store.discover(peer, start if incoming else dialog.date, incoming=incoming)
        if incoming:
            self.panels.kick(found.id)

    async def _sync(self, conversation_id: int) -> float | None:
        """Read new history of an enabled chat into the delivery queue."""
        conversation = self.store.conversation(conversation_id)
        if not conversation or conversation.state != "enabled":
            self._expected.pop(conversation_id, None)
            return None
        if not conversation.dirty or not self.bale.online:
            return None
        try:
            messages, truncated = await self.bale.messages_since(
                conversation.peer, conversation.since, self._catch_up
            )
        except NotConnected:
            return None
        except NoAnswer:
            return PAUSE
        self.store.ingest(conversation, messages, self.bale.me)
        if truncated and conversation.topic_id:
            text = f"Only the newest {self._catch_up} messages are copied. Older ones stay on Bale."
            self._spawn(self._say(text, conversation.topic_id, None))
        self.deliveries.kick(conversation_id)
        self._show_statuses()  # history may have confirmed a send
        delay = self._missing(conversation_id)
        current = self.store.conversation(conversation_id)
        if delay is None and current and current.dirty:
            return 0.05  # the decision changed while history was loading, so read it again
        return delay

    def _missing(self, conversation_id: int) -> float | None:
        """Look again if Bale announced a message that its history does not show yet."""
        waiting = {
            message_id: tries + 1
            for message_id, tries in self._expected.pop(conversation_id, {}).items()
            if tries < 4 and not self.store.knows(conversation_id, message_id)
        }
        if not waiting:
            return None
        self._expected[conversation_id] = waiting
        self.store.mark_dirty(conversation_id)
        return float(max(waiting.values()))

    # ---- topics and panels ----

    async def _panel(self, conversation_id: int) -> float | None:
        """Give a chat its topic and keep the message with the buttons up to date."""
        while True:
            conversation = self.store.conversation(conversation_id)
            if not conversation or conversation.state in ("quiet", "excluded"):
                return None
            try:
                if conversation.state == "new":
                    info = await self._classify(conversation.peer)
                    self.store.classify(conversation_id, info)
                    if info.excluded:
                        log.info("Skipped a chat: %s", info.excluded)
                    continue
                if conversation.topic_id is None:
                    if conversation.state == "ignored":
                        return None  # never bring back a topic the owner deleted
                    topic = await self.telegram.create_topic(render.topic_name(conversation))
                    self.store.set_topic(conversation_id, topic)
                    self.deliveries.kick(conversation_id)
                    continue
                if conversation.panel_shown == conversation.panel_rev:
                    return None
                await self._show_panel(conversation)
            except NotConnected:
                return None
            except TopicGone:
                assert conversation.topic_id
                self.store.forget_topic(conversation_id, conversation.topic_id)
            except TelegramUnavailable:
                return PAUSE

    async def _show_panel(self, conversation: Conversation) -> None:
        assert conversation.topic_id
        text, buttons = render.panel(conversation)
        panel_id = conversation.panel_id
        if panel_id is None or not await self.telegram.edit_text(
            panel_id, text.text, entities=text.entities, buttons=buttons
        ):
            panel_id = await self.telegram.send_text(
                text.text,
                conversation.topic_id,
                entities=text.entities,
                buttons=buttons,
                silent=conversation.state != "pending",
            )
        self.store.set_panel(
            conversation.id, conversation.topic_id, panel_id, conversation.panel_rev
        )

    async def _classify(self, peer: Peer) -> PeerInfo:
        if peer.type == USER and peer.id in self._excluded_users:
            return PeerInfo("", 0, "excluded in the configuration")
        return await self.bale.describe(peer)

    # ---- Bale to Telegram ----

    async def _deliver(self, conversation_id: int) -> float | None:
        while True:
            conversation = self.store.conversation(conversation_id)
            if not conversation or conversation.state != "enabled":
                return None
            item = self.store.next_queued(conversation_id)
            if not item:
                return None
            if conversation.topic_id is None:
                self.panels.kick(conversation_id)
                return None
            path = self._media_dir / f"in-{conversation_id}-{item.bale_id}"
            try:
                await self._deliver_one(conversation, item, path)
            except _Later as later:
                return later.delay
            except TopicGone:
                self.store.forget_topic(conversation_id, conversation.topic_id)
                self.panels.kick(conversation_id)
                return None
            except TelegramUnavailable:
                return PAUSE
            except TelegramError as error:
                # 401 and 403 mean a revoked token or a blocked bot. Keep the queue.
                log.warning("Telegram refused a message (%d)", error.code)
                return 60
            finally:
                path.unlink(missing_ok=True)

    async def _deliver_one(self, conversation: Conversation, item: Queued, path: Path) -> None:
        topic = conversation.topic_id
        assert topic
        message = item.message()
        name = ""
        if conversation.peer_type == GROUP and message.sender_id != self.bale.me:
            name = await self._name(message.sender_id)
        quoted = None
        if message.quote:
            quoted = self.store.telegram_id(conversation.id, message.quote.message_id, topic)
        copy = render.bale_message(conversation, message, self.bale.me, name, quoted is not None)
        if copy.media:
            await self._fetch(item, copy, path)
        # The download can take minutes. Do not deliver on a decision that has changed.
        current = self.store.conversation(conversation.id)
        if not current or current.nonce != conversation.nonce or current.topic_id != topic:
            return
        try:
            sent = await self._show_copy(copy, path, topic, quoted)
        except (TelegramUnavailable, TopicGone):
            raise
        except TelegramError as error:
            if error.code != 400:
                raise
            text = "[Telegram could not show this message. Open Bale to see it.]"
            sent = [await self.telegram.send_text(text, topic)]
        self.store.mark_delivered(item, topic, sent)

    async def _fetch(self, item: Queued, copy: render.Copy, path: Path) -> None:
        """Download the media, or replace it with a line that says why it is missing."""
        media = copy.media
        assert media
        label = render.NAMES[media.kind]
        if media.size > UPLOAD_LIMIT:
            megabytes = media.size // 1_000_000
            reason = f"{label}, {megabytes} MB. Too large for Telegram"
        else:
            try:
                await self.bale.download(media, path)
                if path.stat().st_size:
                    return
                reason = f"empty {label}"
            except NotConnected:
                raise _Later from None
            except (NoAnswer, Refused) as error:
                tries = self.store.count_attempt(item)
                final = isinstance(error, Refused) and error.final
                if not self.bale.online:
                    raise _Later from None
                if not final and tries < 5:
                    raise _Later(_backoff(tries)) from None
                reason = f"{label} that Bale did not deliver"
        copy.media = None
        copy.body = f"[{reason[0].upper()}{reason[1:]}. Open Bale to see it.]\n{copy.body}".strip()

    async def _show_copy(
        self, copy: render.Copy, path: Path, topic: int, quoted: int | None
    ) -> list[int]:
        """Send one message, as several if it is too long. Returns the Telegram ids."""
        sent: list[int] = []
        parts = render.text_parts(copy.head, copy.body)
        if media := copy.media:
            fits = render.caption_fits(copy)
            caption = parts[0] if fits else render.Rich()
            kind = media.kind
            if kind == "photo" and path.stat().st_size > PHOTO_LIMIT:
                kind = "file"
            name, mime = _file_name(media), media.mime or "application/octet-stream"

            async def attempt(kind: str) -> int:
                return await self.telegram.send_media(
                    kind, path, name, mime, topic,
                    caption=caption.text, entities=caption.entities,
                    reply_to=quoted, silent=copy.silent,
                )  # fmt: skip

            try:
                sent.append(await attempt(kind))
            except (TelegramUnavailable, TopicGone):
                raise
            except TelegramError as error:
                if error.code != 400 or kind == "file":
                    raise
                sent.append(await attempt("file"))  # for example an unusual photo shape
            if fits:
                return sent
            quoted = None
        for part in parts:
            sent.append(
                await self.telegram.send_text(
                    part.text,
                    topic,
                    entities=part.entities,
                    reply_to=None if sent else quoted,
                    silent=copy.silent,
                )  # fmt: skip
            )
        return sent

    async def _name(self, user_id: int) -> str:
        if name := self.store.name(user_id):
            return name
        try:
            self.store.save_names(await self.bale.user_names([user_id]))
        except (NoAnswer, NotConnected, Refused):
            pass
        return self.store.name(user_id, max_age=float("inf")) or "Unknown member"

    # ---- Telegram to Bale ----

    async def _send(self, conversation_id: int) -> float | None:
        """Send a chat's messages in the order they were written."""
        while item := self.store.next_outgoing(conversation_id):
            if not self.bale.online:
                for outbox_id in self.store.show_waiting(conversation_id):
                    self.statuses.kick(outbox_id)
                return None
            if (wait := item.not_before - time.time()) > 0:
                return wait
            try:
                await self._send_one(item)
            except _Later as later:
                return later.delay
            finally:
                self.statuses.kick(item.id, self._status_delay if self.bale.online else 0)
        return None

    async def _send_one(self, item: Outgoing) -> None:
        assert item.peer_type is not None and item.peer_id is not None and item.bale_id
        peer = Peer(item.peer_type, item.peer_id)
        if item.first_attempt is not None and await self._already_sent(item, peer):
            return
        conversation = self.store.conversation(item.conversation_id or 0)
        if not conversation or conversation.state != "enabled":
            self.store.fail(item.id, "Syncing is off for this chat.")
            return
        reply = None
        if item.reply_to is not None:
            reply = self.store.bale_reference(conversation.id, item.reply_to)
            if reply is None:
                self.store.fail(item.id, "The message you replied to did not reach Bale.")
                return
        if item.file:
            content = await self._media(item, json.loads(item.file), peer, conversation.chat_type)
            if content is None:
                return
        else:
            content = text_content(item.text)
        started = self.store.begin_send(item)
        if started == "off":
            self.store.fail(item.id, "Syncing is off for this chat.")
        if started != "go":
            return
        try:
            date = await self.bale.send(peer, conversation.chat_type, item.bale_id, content, reply)
        except Refused as error:
            if error.final:
                self.store.fail(item.id, f"Bale refused it: {error.message[:100] or error.code}")
                return
            self._retry_later(item, "uncertain", "checking")
        except (NoAnswer, NotConnected):
            self._retry_later(item, "uncertain", "checking")
        else:
            self.store.mark_sent(item.id, date or now_ms(), self.bale.me)

    async def _already_sent(self, item: Outgoing, peer: Peer) -> bool:
        """Settle an earlier attempt by looking for its id in Bale's history."""
        assert item.first_attempt is not None and item.bale_id
        try:
            date = await self.bale.find_message(
                peer, item.bale_id, item.first_attempt - CLOCK_MARGIN
            )
        except TooLong:
            text = "Bale may already have it. Check the chat in Bale before you try again."
            self.store.fail(item.id, text)
            return True
        except NotConnected:
            raise _Later from None
        except (NoAnswer, Refused):
            self._retry_later(item, "uncertain", "checking")
        if date is not None:
            self.store.mark_sent(item.id, date, self.bale.me)
            return True
        if item.attempts >= MAX_TRIES:
            self.store.fail(item.id, "Bale did not accept it after several tries.")
            return True
        return False

    def _retry_later(self, item: Outgoing, state: str, show: str) -> None:
        delay = _backoff(item.attempts)
        self.store.postpone(item.id, state, delay, show)
        raise _Later(delay)

    async def _media(self, item: Outgoing, file: dict[str, Any], peer: Peer, chat_type: int):
        """Move a file from Telegram to Bale's storage. None if that failed for good."""
        media = Media(**json.loads(item.uploaded)) if item.uploaded else None
        if media is None:
            path = self._media_dir / f"out-{item.id}"
            state = "queued" if item.first_attempt is None else "uncertain"
            try:
                await self.telegram.download(file["file_id"], path)
                media = await self.bale.upload(
                    path, file["name"], file["mime"], peer, chat_type, file["kind"]
                )
            except NotConnected:
                raise _Later from None
            except (TelegramUnavailable, NoAnswer, Refused) as error:
                if isinstance(error, Refused) and error.final:
                    self.store.fail(item.id, f"Bale refused the file: {error.message[:100]}")
                    return None
                if item.attempts >= MAX_TRIES:
                    self.store.fail(item.id, "The file could not be transferred.")
                    return None
                self._retry_later(item, state, "waiting")
            except TelegramError:
                self.store.fail(item.id, "Telegram did not hand over the file.")
                return None
            finally:
                path.unlink(missing_ok=True)
            self.store.save_upload(item.id, media)
        return media_content(media, item.text, file["width"], file["height"], file["seconds"])

    # ---- status and read marks ----

    async def _status(self, outbox_id: int) -> float | None:
        """Make the mark on the owner's message match its real state."""
        while True:
            item = self.store.outgoing(outbox_id)
            if not item or item.show == item.shown:
                return None
            try:
                await self._show_status(item)
            except TelegramUnavailable:
                return PAUSE
            except TelegramError as error:
                log.warning("Could not show a message status (%d)", error.code)
            self.store.set_shown(outbox_id, item.show)

    async def _show_status(self, item: Outgoing) -> None:
        if item.show == "seen":
            await self.telegram.react(item.telegram_id, "👀")
            return
        if item.show == "sent":
            await self.telegram.react(item.telegram_id, "👍")
            if item.note_id:
                await self.telegram.delete(item.note_id)
                self.store.note(item.id, None)
            return
        if item.shown and item.show not in ("waiting", "checking"):
            await self.telegram.react(item.telegram_id, None)
        text, buttons = render.note(item)
        if item.note_id and await self.telegram.edit_text(item.note_id, text, buttons=buttons):
            return
        note_id = await self.telegram.send_text(
            text, item.topic_id, reply_to=item.telegram_id, buttons=buttons,
            silent=item.show in ("waiting", "checking"),
        )  # fmt: skip
        self.store.note(item.id, note_id)

    async def _read(self, conversation_id: int) -> float | None:
        conversation = self.store.conversation(conversation_id)
        if not conversation or conversation.state != "enabled" or not conversation.read_wanted:
            return None
        if not self.bale.online:
            return None
        try:
            await self.bale.mark_read(conversation.peer, conversation.read_wanted)
        except NotConnected:
            return None
        except NoAnswer:
            return 10
        except Refused:
            self.store.read_finished(conversation_id, conversation.read_wanted, ok=False)
            text = "Bale did not accept the read mark for this chat."
            self._spawn(self._say(text, conversation.topic_id, None))
            return None
        self.store.read_finished(conversation_id, conversation.read_wanted, ok=True)
        self.panels.kick(conversation_id)
        return None


_UNSAFE = re.compile(r'[\x00-\x1f/\\:"]+')
_EXTENSIONS = {"photo": "jpg", "video": "mp4", "gif": "mp4", "voice": "ogg", "audio": "mp3"}


def _file_name(media: Media) -> str:
    name = _UNSAFE.sub("_", media.name).strip(". ")[-120:]
    if not name:
        return f"{media.kind}.{_EXTENSIONS.get(media.kind, 'bin')}"
    if media.kind == "voice" and "." not in name:
        return f"{name}.ogg"
    return name
