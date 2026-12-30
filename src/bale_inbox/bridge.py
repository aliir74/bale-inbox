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
from typing import Any, NoReturn

from aiobale.types import MessageContent

from . import render
from .bale.client import BaleUser, TooLong, media_content, text_content
from .bale.models import GROUP, USER, Dialog, Hint, Media, Peer, PeerInfo
from .bale.session import NoAnswer, NotConnected, Refused
from .intake import Action, Intake
from .lanes import Lanes, backoff
from .log import describe
from .store import Chip, Conversation, Outgoing, Queued, Reacted, Store, now_ms
from .telegram import (
    PHOTO_LIMIT,
    UPLOAD_LIMIT,
    Allowed,
    Misfiled,
    Telegram,
    TelegramError,
    TelegramUnavailable,
    TopicGone,
    Withdrawn,
)

log = logging.getLogger(__name__)

MAX_TRIES = 8
OVERLAP = 2 * 60_000  # read this far back again, for messages that history shows late
SETTLE = 30.0  # seconds before "not in history" proves that a message did not arrive
LATE = 10 * 60_000  # a copy that comes this much later shows when the message was written
PAUSE = 5.0  # seconds before trying again when Telegram or Bale does not answer
CLOCK_MARGIN = 10 * 60_000  # tolerated clock difference when looking for a sent message
CLOCK_SPREAD = 1000  # Bale's servers may differ this much from the one that tells the time
FULL_CHECK = 3600.0  # seconds between checks that also ask again who reacted
REACTIONS_BACK = 50  # look for missed reactions on this many of a chat's newest messages
UNKNOWN = "Unknown member"
LIST_PAGE = 40  # chats on one page of the list


class _Later(Exception):
    """Stop this lane for now. `delay` is None if an event will start it again."""

    def __init__(self, delay: float | None = None) -> None:
        self.delay = delay


def _backoff(tries: int) -> float:
    return backoff(tries + 1, 300.0)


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
        auto_sync_people: bool = False,
        status_delay: float = 0.7,
        poll_wait: int = 50,
    ) -> None:
        self.store, self.bale, self.telegram = store, bale, telegram
        self.intake = Intake(store, telegram.owner)
        self._media_dir = media_dir
        self._catch_up, self._sweep_seconds = catch_up, sweep_seconds
        self._excluded_users, self._auto_sync_people = excluded_users, auto_sync_people
        self._status_delay, self._poll_wait = status_delay, poll_wait
        self.panels = Lanes("panel", self._panel, max_backoff=1800)
        self.syncs = Lanes("sync", self._sync, parallel=4)
        self.deliveries = Lanes("deliver", self._deliver)
        self.sends = Lanes("send", self._send)
        self.reads = Lanes("read", self._read)
        self.statuses = Lanes("status", self._status, parallel=4)
        self.sweeps = Lanes("sweep", self._sweep, parallel=1)
        self.reactions = Lanes("reaction", self._react, parallel=2)
        self.removals = Lanes("delete topic", self._remove_topic)  # its keys are topic ids
        self._lanes = (
            self.panels, self.syncs, self.deliveries, self.sends,
            self.reads, self.statuses, self.sweeps, self.reactions, self.removals,
        )  # fmt: skip
        # Announced messages that history did not show yet: {chat: {id: (date, tries)}}
        self._expected: dict[int, dict[int, tuple[int, int]]] = {}
        # Messages with new reactions: {chat: {id: date}}, and the chats to look through again.
        self._reacted: dict[int, dict[int, int]] = {}
        self._recheck: dict[int, bool] = {}  # True asks again who reacted
        self._full_check_at = float("-inf")
        # Everything the owner did in Telegram so far was read. Until then nothing is sent or
        # delivered, because the next update could be an Ignore or a Cancel.
        self._current = False
        self._check_now = asyncio.Event()
        self._no_topics_until = 0.0  # set when Telegram does not use the topics it creates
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
        self.store.redraw_panels(render.PANEL_VERSION)
        for conversation in self.store.conversations(
            "quiet", "new", "pending", "enabled", "ignored"
        ):
            if self._left_out(conversation.peer):
                self.store.exclude(conversation.id)
        self.bale.on_hint = self._hint
        self.bale.on_reacted = self._on_reacted
        self.bale.on_online = self._online
        self.bale.on_rejected = self._rejected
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

    def _online(self) -> None:
        """Bale is back. First read what the owner did in Telegram meanwhile, then resume."""
        self._told_rejected = False
        self._current = False
        self._check_now.set()
        self.sweeps.kick(0)

    def _resume(self) -> None:
        """Start every lane that has work."""
        for conversation in self.store.conversations(
            "new", "pending", "enabled", "ignored", "excluded"
        ):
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
        for topic_id in self.store.topics_to_delete():
            self.removals.kick(topic_id)
        self._check_reactions()
        self._show_statuses()

    def _show_statuses(self) -> None:
        for outbox_id in self.store.statuses_to_show():
            self.statuses.kick(outbox_id)

    def _rejected(self) -> None:
        if not self._told_rejected:
            self._told_rejected = True
            self._spawn(self._tell_rejected())

    async def _tell_rejected(self) -> None:
        text = "Bale refused the saved login. Run bale-inbox login on the Mac, then restart."
        try:
            await self._say(text, None, None)
        except TelegramError:
            self._told_rejected = False  # so the next refusal says it again
            raise

    def _spawn(self, work: Coroutine[Any, Any, Any]) -> None:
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
            try:
                updates = await self._updates()
                failures = 0
            except TelegramError as error:
                if error.code in (401, 404):
                    raise  # a wrong token never starts working
                self._current = False
                failures += 1
                log.warning("Telegram polling failed (%d)", error.code)
                await asyncio.sleep(backoff(failures, 60))
                continue
            if updates is None:
                continue
            for update in updates:
                for action in self.intake.handle(update, self.bale.online):
                    self._act(action)
            if not updates and not self._current and not self._check_now.is_set():
                self._current = True
                self._resume()

    async def _updates(self) -> list[dict[str, Any]] | None:
        """Wait for updates. None if Bale came back meanwhile and the wait has to start over."""
        self._check_now.clear()
        offset = self.store.get("offset")
        request = asyncio.create_task(
            self.telegram.updates(
                int(offset) if offset else None, self._poll_wait if self._current else 0
            )
        )
        interrupt = asyncio.create_task(self._check_now.wait())
        try:
            await asyncio.wait({request, interrupt}, return_when=asyncio.FIRST_COMPLETED)
            return await request if request.done() else None
        finally:
            for task in (request, interrupt):
                task.cancel()
            await asyncio.gather(request, interrupt, return_exceptions=True)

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
        elif kind == "moved":
            text = "The buttons moved to the end of this topic."
            self._spawn(self.telegram.edit_text(args[0], text))
        elif kind == "delete_topic":
            self.removals.kick(args[0])
        elif kind == "answer":
            self._spawn(self.telegram.answer(*args))
        elif kind == "say":
            self._spawn(self._say(*args))
        elif kind == "chats":
            self._spawn(self._send_chats(args[0]))
        elif kind == "refresh_chats":
            self._spawn(self._refresh_chats())
        else:
            assert kind == "report", kind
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
        pages = -(-len(chats) // LIST_PAGE)
        page = max(0, min(int(self.store.get("list_page") or 0), pages - 1))
        lines, buttons = [], []
        for chat in chats[page * LIST_PAGE : (page + 1) * LIST_PAGE]:
            name = render.topic_name(chat)
            mark = {"enabled": "✅", "ignored": "🔕", "pending": "❔"}[chat.state]
            lines.append(f"{mark} {name[:60]}")
            verb = "ignore" if chat.state == "enabled" else "sync"
            label = ("Stop: " if verb == "ignore" else "Sync: ") + name[:40]
            buttons.append([render.button(label, f"c:{chat.id}:{chat.nonce}:{verb}")])
        if pages > 1:
            lines.append(f"\nPage {page + 1} of {pages}")
            turns = (("Previous page", page - 1), ("Next page", page + 1))
            buttons.append([render.button(t, f"l:{to}") for t, to in turns if 0 <= to < pages])
        return "✅ synced   🔕 ignored   ❔ waiting for you\n\n" + "\n".join(lines), buttons

    async def _send_chats(self, topic: int | None) -> None:
        text, buttons = self._chats()
        self.store.set("list_id", await self.telegram.send_text(text, topic, buttons=buttons))

    async def _refresh_chats(self) -> None:
        if list_id := self.store.get("list_id"):
            text, buttons = self._chats()
            if not await self.telegram.edit_text(int(list_id), text, buttons=buttons):
                await self._send_chats(None)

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
                self._found(hint.peer, baseline + 1, hint.message_id, hint.date, incoming=True)
            return
        self.store.hear(conversation.id, hint.date)
        if conversation.state == "new":
            self._offer(conversation, hint.message_id, hint.date)
        elif conversation.state == "pending":
            self._await(conversation.id, hint.message_id, hint.date)
        elif conversation.state == "enabled":
            self._look_for(conversation, hint.message_id, hint.date)

    def _found(self, peer: Peer, since: int, message_id: int, date: int, *, incoming: bool) -> None:
        """Record a chat the bridge has not offered yet, and offer it if someone else wrote."""
        found = self.store.discover(peer, since, incoming=incoming)
        self.store.hear(found.id, date)
        if self._left_out(peer):
            self.store.exclude(found.id)
        elif incoming:
            self._offer(found, message_id, date)

    def _offer(self, conversation: Conversation, message_id: int, date: int) -> None:
        self._await(conversation.id, message_id, date)
        self.panels.kick(conversation.id)

    def _await(self, conversation_id: int, message_id: int, date: int) -> None:
        """Remember the newest messages of a chat that may be synced soon.

        History can show them later than Bale announces them.
        """
        expected = self._expected.setdefault(conversation_id, {})
        expected[message_id] = (date, 0)
        while len(expected) > 5:
            del expected[next(iter(expected))]

    def _auto(self, peer: Peer) -> bool:
        return self._auto_sync_people and peer.type == USER

    def _left_out(self, peer: Peer) -> bool:
        return peer.type == USER and peer.id in self._excluded_users

    def _look_for(self, conversation: Conversation, message_id: int, date: int) -> None:
        """Bale says that an enabled chat has this message. Read it, unless it is known."""
        if self.store.knows(conversation.id, message_id):
            return
        expected = self._expected.setdefault(conversation.id, {})
        expected.setdefault(message_id, (date or conversation.since, 0))
        self.store.mark_dirty(conversation.id)
        self.syncs.kick(conversation.id)

    async def _sweep_timer(self) -> None:
        while True:
            await asyncio.sleep(self._sweep_seconds)
            self.store.tidy()
            self.sweeps.kick(0)
            self._check_reactions()

    async def _read_clock(self) -> int | None:
        """How far Bale's clock is ahead now at most. None if Bale did not tell its time."""
        ahead = await self.bale.session.clock()
        if ahead is None:
            return None
        self.store.set_bale_clock(ahead + CLOCK_SPREAD)
        return ahead + CLOCK_SPREAD

    async def _sweep(self, _: int) -> float | None:
        """Compare the chat list with what is stored, to catch anything no push announced."""
        if not self.bale.online:
            return None
        await self._read_clock()
        baseline = self.store.baseline()
        through = max(int(self.store.get("swept") or 0), baseline)
        newest, before, seen, failed = through, -1, set(), False
        try:
            for _page in range(20):
                page = await self.bale.dialogs(before)
                fresh = [d for d in page if d.peer not in seen]
                if not fresh:
                    break
                for dialog in fresh:
                    seen.add(dialog.peer)
                    newest = max(newest, dialog.date)
                    try:
                        await self._consider(dialog, baseline)
                    except Refused as error:  # one closed chat must not hide the others
                        failed |= not error.final
                    except NoAnswer:
                        failed = True
                # Pinned chats come first whatever their date, so look at the last one only.
                if fresh[-1].sort_date <= through:
                    break
                before = fresh[-1].sort_date + 1  # chats can share a date across a page border
        except NotConnected:
            return None
        except (NoAnswer, Refused):
            failed = True
        if failed:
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
            if dialog.date >= conversation.floor:
                self._look_for(conversation, dialog.message_id, dialog.date)
            if dialog.date > conversation.since:
                # The newest message can be a known one that the bridge sent itself. It says
                # nothing about what came in before it.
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
        since = start if incoming else dialog.date
        self._found(peer, since, dialog.message_id, dialog.date, incoming=incoming)

    async def _sync(self, conversation_id: int) -> float | None:
        """Read new history of an enabled chat into the delivery queue."""
        conversation = self.store.conversation(conversation_id)
        if not conversation or conversation.state != "enabled":
            self._expected.pop(conversation_id, None)
            return None
        if not conversation.dirty or not self.bale.online:
            return None
        if self.store.reopened(conversation_id):
            ahead = await self._read_clock()
            if ahead is None:
                return PAUSE  # without the time, an ignored message could look like a new one
            self.store.settle(conversation, ahead)
            self.panels.kick(conversation_id)  # it shows the start
            return 0.001  # look at the chat again and read from there
        announced = [date for date, _ in self._expected.get(conversation_id, {}).values()]
        start = max(conversation.floor, min([conversation.since, *announced]) - OVERLAP)
        try:
            # One more than the limit, to see whether it cuts off anything new.
            messages, truncated = await self.bale.messages_since(
                conversation.peer, start, self._catch_up + 1
            )
        except NotConnected:
            return None
        except NoAnswer:
            return PAUSE
        if len(messages) > self._catch_up:
            # Up to `since` everything was read. Something new can hide behind a later message,
            # even a known one: that may be the owner's own, sent from here.
            extra, *messages = messages
            truncated = extra.date > conversation.since or not self.store.knows(
                conversation_id, extra.id
            )
        with self.store.transaction():
            stored = self.store.ingest(conversation, messages, self.bale.me, truncated=truncated)
            if truncated and stored:
                limit = f"Only the newest {self._catch_up} messages are copied."
                self.store.tell(conversation_id, f"{limit} Older ones stay on Bale.")
        self.deliveries.kick(conversation_id)
        self._show_statuses()  # history may have confirmed a send
        delay = self._missing(conversation_id)
        current = self.store.conversation(conversation_id)
        if delay is None and current and current.dirty:
            return 0.05  # the decision changed while history was loading, so read it again
        return delay

    def _missing(self, conversation_id: int) -> float | None:
        """Look again if Bale announced a message that its history does not show yet."""
        conversation = self.store.conversation(conversation_id)
        floor = conversation.floor if conversation else 0
        waiting = {
            message_id: (date, tries + 1)
            for message_id, (date, tries) in self._expected.pop(conversation_id, {}).items()
            if tries < 4 and date >= floor and not self.store.knows(conversation_id, message_id)
        }
        if not waiting:
            return None
        self._expected[conversation_id] = waiting
        self.store.mark_dirty(conversation_id)
        return float(max(tries for _, tries in waiting.values()))

    # ---- topics and panels ----

    async def _panel(self, conversation_id: int) -> float | None:
        """Give a chat its topic and keep the message with the buttons up to date."""
        created = False
        while True:
            conversation = self.store.conversation(conversation_id)
            if not conversation or conversation.state == "quiet":
                return None
            try:
                if conversation.state == "new":
                    info = await self._classify(conversation.peer)
                    auto = self._auto(conversation.peer)
                    self.store.classify(conversation_id, info, enable=auto)
                    if info.excluded:
                        self._expected.pop(conversation_id, None)
                        log.info("Skipped a chat: %s", info.excluded)
                    elif auto:
                        self.syncs.kick(conversation_id)
                    continue
                if conversation.topic_id is None:
                    if conversation.state in ("ignored", "excluded"):
                        return None  # never bring back a topic the owner deleted
                    if (wait := self._no_topics_until - time.monotonic()) > 0:
                        return wait
                    topic = await self.telegram.create_topic(
                        render.topic_name(conversation), render.topic_icon(conversation)
                    )
                    self.store.set_topic(conversation_id, topic)
                    created = True
                    continue
                if conversation.panel_shown == conversation.panel_rev:
                    self.deliveries.kick(conversation_id)  # messages may wait for the topic
                    return None
                await self._show_panel(conversation)
            except NotConnected:
                return None
            except TopicGone:
                assert conversation.topic_id
                self.store.forget_topic(conversation_id, conversation.topic_id)
                if created:
                    # Do not fill the chat with topics that Telegram does not use.
                    log.error("Telegram does not keep messages in a new topic")
                    self._no_topics_until = time.monotonic() + 1800
            except TelegramUnavailable:
                return PAUSE

    async def _show_panel(self, conversation: Conversation) -> None:
        assert conversation.topic_id
        text, buttons = render.panel(
            conversation,
            self.store.confirming(conversation),
            self.store.reopened(conversation.id),
        )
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
        self.store.set_panel(conversation, panel_id)

    async def _remove_topic(self, topic_id: int) -> float | None:
        """Delete a topic the owner gave up. No chat points at it any more."""
        refused = self.store.deletion_refused(topic_id)
        try:
            if refused:
                await self._tell_refused(topic_id)
            else:
                await self.telegram.delete_topic(topic_id)
        except TelegramUnavailable:
            return PAUSE
        except TopicGone:
            pass  # deleted by an earlier try, or by the owner
        except TelegramError as error:
            log.warning("Telegram did not delete a topic (%d)", error.code)
            if refused or error.code != 400:
                return 60
            self.store.refuse_deletion(topic_id)
            return 0.001  # now tell the owner
        self.store.topic_deleted(topic_id)
        return None

    async def _tell_refused(self, topic_id: int) -> None:
        rest = "Delete it yourself. It is not synced."
        try:
            await self._say(f"Telegram did not delete this topic. {rest}", topic_id, None)
        except Misfiled:  # the topic may still be there, so say it where it can be seen
            name = self.store.title_before(topic_id) or "a Bale chat"
            await self._say(f"Telegram did not delete the topic of {name}. {rest}", None, None)

    async def _classify(self, peer: Peer) -> PeerInfo:
        if self._left_out(peer):
            return PeerInfo("", 0, "excluded in the configuration")
        return await self.bale.describe(peer)

    # ---- Bale to Telegram ----

    async def _deliver(self, conversation_id: int) -> float | None:
        while True:
            conversation = self.store.conversation(conversation_id)
            if not conversation or conversation.state != "enabled" or not self._current:
                return None
            item = self.store.next_queued(conversation_id)
            notice = self.store.notice(conversation_id)
            if not item and not notice:
                return None
            if conversation.topic_id is None:
                if not self.panels.waiting(conversation_id):
                    self.panels.kick(conversation_id)
                return None
            path = self._media_dir / f"in-{conversation_id}-{item.bale_id if item else 0}"
            try:
                if notice:  # it explains the messages after it
                    await self._say(notice, conversation.topic_id, None)
                    self.store.told(conversation_id, notice)
                else:
                    assert item  # one of the two is there
                    await self._deliver_one(conversation, item, path)
            except _Later as later:
                return later.delay
            except Withdrawn:
                continue  # the owner decided otherwise while the message waited its turn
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
        late = now_ms() - message.date > LATE
        copy = render.bale_message(
            conversation, message, self.bale.me, name, quoted is not None, late
        )
        if self.store.queued(conversation.id) > 1:
            copy.silent = True  # while catching up, only the newest message makes a sound
        if copy.media and not item.progress and not await self._fetch(item, copy, path):
            return  # it is stored as text now, so the next round shows it

        allowed = self._still(conversation)
        try:
            await self._show_copy(item, copy, path, topic, quoted, allowed)
        except (TelegramUnavailable, TopicGone):
            raise
        except TelegramError as error:
            if error.code not in (400, 413):
                raise
            text = "[Telegram could not show this message. Open Bale to see it.]"
            shown = await self.telegram.send_text(text, topic, allowed=allowed)
            self.store.mark_shown(item, topic, shown, item.progress, last=True)

    def _still(self, conversation: Conversation) -> Allowed:
        """Asked right before a message leaves: is the chat as it was when the work began?"""

        def allowed() -> bool:
            current = self.store.conversation(conversation.id)
            return bool(
                self._current
                and current
                and current.state == "enabled"
                and current.epoch == conversation.epoch
                and current.topic_id == conversation.topic_id
            )

        return allowed

    async def _fetch(self, item: Queued, copy: render.Copy, path: Path) -> bool:
        """Download the media. If that is impossible, store a line that says so instead."""
        media = copy.media
        assert media
        label = render.NAMES[media.kind]
        size = media.size
        reason = f"{label} that Bale did not deliver"
        if size <= UPLOAD_LIMIT:
            try:
                await self.bale.download(media, path)
                size = path.stat().st_size  # Bale's own number can be missing or wrong
                if 0 < size <= UPLOAD_LIMIT:
                    return True
                reason = f"empty {label}"
            except NotConnected:
                raise _Later from None
            except (NoAnswer, Refused) as error:
                if not self.bale.online:
                    raise _Later from None
                tries = self.store.count_attempt(item)
                final = isinstance(error, Refused) and error.final
                if not final and tries < 5:
                    raise _Later(_backoff(tries)) from None
        if size > UPLOAD_LIMIT:
            reason = f"{label}, {size // 1_000_000} MB. Too large for Telegram"
        line = f"[{reason[0].upper()}{reason[1:]}. Open Bale to see it.]"
        self.store.drop_media(item, f"{line}\n{copy.body}".strip())
        return False

    async def _show_copy(
        self,
        item: Queued,
        copy: render.Copy,
        path: Path,
        topic: int,
        quoted: int | None,
        allowed: Allowed,
    ) -> None:
        """Send one message, as several if it is too long.

        Each part is recorded as soon as Telegram has it, so a failure halfway repeats nothing.
        `progress` counts the media as 1 and then the characters of the text.
        """
        done, media = item.progress, copy.media
        if media and not done:
            fits = render.caption_fits(copy)
            caption = render.Rich(copy.head.text, copy.head.entities).add(copy.body)
            shown = await self._show_media(
                media, path, topic, caption if fits else render.Rich(), quoted, copy.silent, allowed
            )
            done = 1
            self.store.mark_shown(item, topic, shown, done, last=fits)
            if fits:
                return
        start = done - 1 if media else done
        head = render.Rich() if start else copy.head
        parts = render.text_parts(head, copy.body[start:])
        for number, (part, reached) in enumerate(parts, 1):
            shown = await self.telegram.send_text(
                part.text,
                topic,
                entities=part.entities,
                reply_to=None if done else quoted,
                silent=copy.silent or done > 0,  # one message makes one sound
                allowed=allowed,
            )
            done = start + reached + (1 if media else 0)
            self.store.mark_shown(item, topic, shown, done, last=number == len(parts))

    async def _show_media(
        self,
        media: Media,
        path: Path,
        topic: int,
        caption: render.Rich,
        quoted: int | None,
        silent: bool,
        allowed: Allowed,
    ) -> int:
        name, mime = _file_name(media), media.mime or "application/octet-stream"

        async def attempt(kind: str) -> int:
            return await self.telegram.send_media(
                kind, path, name, mime, topic, caption=caption.text, entities=caption.entities,
                reply_to=quoted, silent=silent, allowed=allowed,
            )  # fmt: skip

        kind = media.kind
        if kind == "sticker":
            mime = "image/webp"  # Telegram also takes a PNG under this name
            if caption.text:
                kind = "photo"  # a sticker cannot say who sent it or what it answers
        if kind == "photo" and path.stat().st_size > PHOTO_LIMIT:
            kind = "file"
        try:
            return await attempt(kind)
        except (TelegramUnavailable, TopicGone):
            raise
        except TelegramError as error:
            if error.code != 400 or kind == "file":
                raise
            return await attempt("file")  # for example an unusual photo shape

    async def _name(self, user_id: int) -> str:
        if name := self.store.name(user_id):
            return name
        try:
            self.store.save_names(await self.bale.user_names([user_id]))
        except (NoAnswer, NotConnected, Refused):
            pass
        return self.store.name(user_id, max_age=float("inf")) or UNKNOWN

    # ---- reactions ----

    def _on_reacted(self, message_id: int) -> None:
        """Bale says that someone reacted, or took a reaction back."""
        if found := self.store.delivered_in(message_id):
            conversation_id, date = found
            self._reacted.setdefault(conversation_id, {})[message_id] = date
            self.reactions.kick(conversation_id)

    def _check_reactions(self) -> None:
        """Look for reactions that no push announced, for example during an outage.

        Bale tells the counts of many messages at once, but who reacted only one by one. So a
        reaction that passed from one person to another is looked for less often.
        """
        full = time.monotonic() - self._full_check_at >= FULL_CHECK
        if full:
            self._full_check_at = time.monotonic()
        for conversation in self.store.conversations("enabled"):
            self._recheck[conversation.id] = full or self._recheck.get(conversation.id, False)
            self.reactions.kick(conversation.id)

    async def _react(self, conversation_id: int) -> float | None:
        """Make the reactions shown in a topic match the ones on Bale."""
        conversation = self.store.conversation(conversation_id)
        if not conversation or conversation.state != "enabled":
            self._reacted.pop(conversation_id, None)
            self._recheck.pop(conversation_id, None)
            return None
        if conversation.topic_id is None or not self.bale.online or not self._current:
            return None  # _resume or the next check starts it again
        pushed = self._reacted.pop(conversation_id, {})
        recheck = self._recheck.pop(conversation_id, None)
        try:
            await self._read_reactions(conversation, pushed, recheck)
        except (NoAnswer, NotConnected, Refused) as error:
            if isinstance(error, Refused) and error.final:
                log.warning("Bale did not show the reactions of a chat (%d)", error.code)
                return None  # asking again gets the same answer
            self._reacted[conversation_id] = pushed | self._reacted.get(conversation_id, {})
            if recheck is not None:
                again = self._recheck.get(conversation_id, False)
                self._recheck[conversation_id] = recheck or again
            return None if isinstance(error, NotConnected) else PAUSE
        try:
            for item in self.store.reactions_to_show(conversation):
                try:
                    await self._show_reactions(conversation, item)
                except TopicGone:
                    raise
                except TelegramError as error:
                    if error.code != 400:
                        raise
                    # It would be refused again, so do not let it hold up the others.
                    log.warning("Telegram refused the reactions of a message")
                    self.store.reactions_shown(conversation_id, item, item.note_id)
        except Withdrawn:
            return None
        except TopicGone:
            self.store.forget_topic(conversation_id, conversation.topic_id)
            self.panels.kick(conversation_id)
        except TelegramUnavailable:
            return PAUSE
        except TelegramError as error:
            log.warning("Telegram refused a reaction (%d)", error.code)
            return 60
        return None

    async def _read_reactions(
        self, conversation: Conversation, pushed: dict[int, int], recheck: bool | None
    ) -> None:
        """`recheck` looks at the recent messages too. True asks again who reacted to them."""
        recent = {} if recheck is None else self.store.recent(conversation, REACTIONS_BACK)
        dates = pushed | recent
        if not dates:
            return
        found = await self.bale.reactions(conversation.peer, list(dates.items()))
        for message_id, reactions in found.items():
            if message_id not in dates:
                continue
            known = self.store.reactions(conversation.id, message_id)
            same = reactions == [(c.emoji, c.count) for c in known]
            named = all(UNKNOWN not in chip.names for chip in known)
            if same and named and not recheck and message_id not in pushed:
                continue
            chips = []
            try:
                for emoji, count in reactions:
                    users = await self.bale.reactors(
                        conversation.peer, message_id, dates[message_id], emoji
                    )
                    names = [
                        "You" if user == self.bale.me else await self._name(user) for user in users
                    ]
                    chips.append(Chip(emoji, count, names))
            except Refused as error:
                if not error.final:
                    raise
                log.warning("Bale did not say who reacted to a message (%d)", error.code)
                continue  # the other messages must not wait for this one
            if chips != known:
                self.store.save_reactions(conversation.id, message_id, chips)

    async def _show_reactions(self, conversation: Conversation, item: Reacted) -> None:
        """Buttons under a copy. A bot cannot add those to the owner's message, so it replies."""
        allowed = self._still(conversation)
        note_id = item.note_id
        if not item.own:
            buttons = render.reaction_buttons(item.chips)
            await self.telegram.edit_buttons(item.telegram_id, buttons, allowed)
        elif not item.chips:
            if note_id:
                await self.telegram.delete(note_id, allowed)
            note_id = None
        else:
            text = render.reaction_text(item.chips)
            if not note_id or not await self.telegram.edit_text(note_id, text, allowed=allowed):
                note_id = await self.telegram.send_text(
                    text,
                    conversation.topic_id,
                    reply_to=item.telegram_id,
                    silent=True,
                    allowed=allowed,
                )
        self.store.reactions_shown(conversation.id, item, note_id)

    # ---- Telegram to Bale ----

    async def _send(self, conversation_id: int) -> float | None:
        """Send a chat's messages in the order they were written."""
        while item := self.store.next_outgoing(conversation_id):
            if not self._current and self.bale.online:
                return None  # _resume starts it again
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
        if not conversation or not self.store.wanted(item):
            self._give_up(item)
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
        if not self._current:  # the owner may have decided otherwise during the upload
            raise _Later
        started = self.store.begin_send(item)
        if started == "off":
            self._give_up(item)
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
            self.store.mark_sent(item.id, date, self.bale.me)

    def _give_up(self, item: Outgoing) -> None:
        """Syncing was turned off after the owner wrote this. It must not go out any more."""
        if item.first_attempt is None:
            self.store.drop(item.id, "Syncing was turned off for this chat.")
        else:
            text = (
                "Bale did not confirm this message before syncing was turned off. Check it there."
            )
            self.store.drop(item.id, text, unsure=True)

    async def _already_sent(self, item: Outgoing, peer: Peer) -> bool:
        """Settle an earlier attempt by looking for its id in Bale's history.

        Being there proves it arrived. Being absent proves nothing right after the attempt,
        because history can lag behind, so that counts only once SETTLE seconds have passed.
        """
        assert item.first_attempt is not None and item.bale_id
        settled_in = SETTLE - (now_ms() - (item.last_attempt or item.first_attempt)) / 1000
        unsure = "Bale may already have it. Check the chat in Bale before you try again."
        try:
            date = await self.bale.find_message(
                peer, item.bale_id, item.first_attempt - CLOCK_MARGIN
            )
        except TooLong:
            self.store.fail(item.id, unsure)
            return True
        except NotConnected:
            raise _Later from None
        except (NoAnswer, Refused) as error:
            if isinstance(error, Refused) and error.final:  # history will never answer
                self.store.fail(item.id, unsure)
                return True
            if not self.store.wanted(item):  # do not hold up what the owner wrote since
                self._give_up(item)
                return True
            self._check_later(item, _backoff(item.checks))
        if date is not None:
            self.store.mark_sent(item.id, date, self.bale.me)
            return True
        if settled_in > 0:
            self._check_later(item, settled_in)
        if item.attempts >= MAX_TRIES:
            self.store.fail(item.id, "Bale did not accept it after several tries.")
            return True
        return False

    def _retry_later(self, item: Outgoing, state: str, show: str) -> NoReturn:
        delay = _backoff(item.attempts)
        self.store.postpone(item.id, state, delay, show, check=False)
        raise _Later(delay)

    def _check_later(self, item: Outgoing, delay: float) -> NoReturn:
        self.store.postpone(item.id, "uncertain", delay, "checking", check=True)
        raise _Later(delay)

    async def _media(
        self, item: Outgoing, file: dict[str, Any], peer: Peer, chat_type: int
    ) -> MessageContent | None:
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
            self.store.save_upload(item, media)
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
        if not self.bale.online or not self._current:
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
_EXTENSIONS = {
    "photo": "jpg",
    "video": "mp4",
    "gif": "mp4",
    "voice": "ogg",
    "audio": "mp3",
    "sticker": "webp",
}


def _file_name(media: Media) -> str:
    name = _UNSAFE.sub("_", media.name).strip(". ")[-120:]
    if not name:
        return f"{media.kind}.{_EXTENSIONS.get(media.kind, 'bin')}"
    if media.kind == "voice" and "." not in name:
        return f"{name}.ogg"
    return name
