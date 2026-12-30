"""Single steps of the bridge, for answers that the fake servers cannot time exactly."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock, Mock, create_autospec

import pytest
from fake_bale import ME, OMID, SARA
from fake_telegram import OWNER

from bale_inbox import bridge as steps
from bale_inbox.bale.client import BaleUser
from bale_inbox.bale.models import (
    BaleMessage,
    Content,
    Dialog,
    Hint,
    Media,
    Peer,
    PeerInfo,
    Reaction,
)
from bale_inbox.bale.session import NoAnswer, NotConnected, Refused
from bale_inbox.bridge import Bridge
from bale_inbox.intake import Action
from bale_inbox.store import Chip, Conversation, Outgoing, Store, now_ms
from bale_inbox.telegram import Telegram, TelegramError, TopicGone

TOPIC = 5
FINAL, BUSY = Refused(7, "PermissionDenied"), Refused(14, "Unavailable")
BLOCKED = TelegramError(403, "bot was blocked by the user")
GONE = TopicGone(400, "message thread not found")
FILE = {
    "kind": "file", "file_id": "f", "name": "a.txt", "mime": "text/plain",
    "width": 0, "height": 0, "seconds": 0,
}  # fmt: skip


@dataclass
class Rig:
    """The bridge with a real store. Lanes only note what they were asked to run."""

    bridge: Bridge
    store: Store
    bale: Mock
    telegram: Mock

    def chat(self, peer: Peer = SARA, state: str = "enabled") -> Conversation:
        found = self.store.discover(peer, 1, incoming=True)
        if state != "new":
            self.store.classify(found.id, PeerInfo("Sara", 1))
            self.store.set_topic(found.id, TOPIC)
        if state == "enabled":
            self.store.enable(found.id)
        return self.read(found)

    def read(self, chat: Conversation) -> Conversation:
        current = self.store.conversation(chat.id)
        assert current
        return current

    def arrive(self, chat: Conversation, content: Content, bale_id: int = 11) -> int:
        message = BaleMessage(bale_id, SARA.id, now_ms(), content)
        assert self.store.ingest(self.read(chat), [message], ME) == 1
        return bale_id

    def show(self, chat: Conversation, bale_id: int = 11) -> int:
        """A message that Telegram has already."""
        self.arrive(chat, Content("text", "hi"), bale_id)
        item = self.store.next_queued(chat.id)
        assert item
        self.store.mark_shown(item, TOPIC, 40, 2, last=True)
        return bale_id

    def write(
        self, chat: Conversation, file: dict | None = None, reply_to: int | None = None
    ) -> int:
        return self.store.enqueue(self.read(chat), 60, 21, "x", file, reply_to, "seen")

    def doubt(self, chat: Conversation, file: dict | None = None) -> int:
        """A message that was sent once, without an answer."""
        outbox_id = self.write(chat, file)
        assert self.store.begin_send(self.item(outbox_id)) == "go"
        self.store.postpone(outbox_id, "uncertain", -1, "checking", check=False)
        return outbox_id

    def item(self, outbox_id: int) -> Outgoing:
        item = self.store.outgoing(outbox_id)
        assert item
        return item

    async def background(self) -> None:
        await asyncio.gather(*self.bridge._tasks)


@pytest.fixture
async def rig(tmp_path: Path) -> AsyncIterator[Rig]:
    store = Store(":memory:")
    bale = create_autospec(BaleUser, instance=True)
    bale.me, bale.online = ME, True
    bale.session = Mock(clock=AsyncMock(return_value=0))
    bale.user_names.return_value = {SARA.id: "Sara"}
    telegram = create_autospec(Telegram, instance=True)
    telegram.owner = OWNER
    telegram.send_text.return_value = 50
    telegram.send_media.return_value = 51
    telegram.create_topic.return_value = 6
    bridge = Bridge(store, bale, telegram, tmp_path, excluded_users=frozenset({OMID.id}))
    bridge._current = True
    for lanes in bridge._lanes:
        lanes.kick = Mock()
    yield Rig(bridge, store, bale, telegram)
    store.close()


# ---- background work and commands ----


async def test_waiting_deliveries_start_again_after_a_reconnect(rig: Rig) -> None:
    chat = rig.chat()
    rig.arrive(chat, Content("text", "hi"))
    rig.bridge._resume()
    rig.bridge.deliveries.kick.assert_called_once_with(chat.id)


async def test_a_failed_background_task_is_logged_without_its_text(
    rig: Rig, caplog: pytest.LogCaptureFixture
) -> None:
    async def broken() -> None:
        raise ValueError("private message text")

    rig.bridge._spawn(broken())
    await rig.background()
    assert "Background task failed: ValueError" in caplog.text
    assert "private message text" not in caplog.text


async def test_the_list_of_chats_can_be_empty(rig: Rig) -> None:
    rig.bridge._act(Action("chats", (None,)))
    await rig.background()
    assert rig.telegram.send_text.await_args.args[0].startswith("No chats yet")


async def test_there_is_no_list_to_refresh_before_the_first_one(rig: Rig) -> None:
    await rig.bridge._refresh_chats()
    rig.telegram.edit_text.assert_not_called()
    rig.telegram.send_text.assert_not_called()


# ---- finding chats and messages ----


async def test_only_the_newest_announcements_of_an_undecided_chat_are_kept(rig: Rig) -> None:
    chat = rig.chat(state="pending")
    for number in range(8):
        rig.bridge._hint(Hint(SARA, number, 100 + number, SARA.id))
    assert list(rig.bridge._expected[chat.id]) == [3, 4, 5, 6, 7]


def dialog(peer: Peer, date: int, sender: int = SARA.id) -> Dialog:
    return Dialog(peer, 1, date, date, sender, service=False)


async def test_a_sweep_needs_a_connection(rig: Rig) -> None:
    rig.bale.online = False
    assert await rig.bridge._sweep(0) is None
    rig.bale.dialogs.assert_not_called()


async def test_a_sweep_reads_a_limited_number_of_pages(rig: Rig) -> None:
    newest = now_ms() + 10**6
    # Every page has one more chat of a type that the bridge does not know.
    rig.bale.dialogs.side_effect = [[dialog(Peer(9, n), newest - n)] for n in range(30)]
    assert await rig.bridge._sweep(0) is None
    assert rig.bale.dialogs.await_count == 20
    assert rig.store.get("swept") == str(newest)
    assert rig.store.by_peer(Peer(9, 0)) is None


@pytest.mark.parametrize(("error", "again"), [(NotConnected(), None), (NoAnswer(), 30), (BUSY, 30)])
async def test_a_sweep_without_the_list_is_not_finished(
    rig: Rig, error: Exception, again: float | None
) -> None:
    rig.bale.dialogs.side_effect = error
    assert await rig.bridge._sweep(0) == again
    assert rig.store.get("swept") is None


async def test_a_sweep_is_repeated_if_one_chat_gave_no_answer(rig: Rig) -> None:
    mine = dialog(SARA, now_ms() + 10**6, sender=ME)  # someone may have written before it
    rig.bale.dialogs.side_effect = [[mine], []]
    rig.bale.messages_since.side_effect = NoAnswer
    assert await rig.bridge._sweep(0) == 30
    assert rig.store.get("swept") is None


async def test_a_sync_forgets_announcements_of_an_ignored_chat(rig: Rig) -> None:
    chat = rig.chat()
    rig.bridge._look_for(chat, 11, 100)
    rig.store.ignore(chat.id)
    assert await rig.bridge._sync(chat.id) is None
    assert rig.bridge._expected == {}
    rig.bale.messages_since.assert_not_called()


@pytest.mark.parametrize(("error", "again"), [(NotConnected(), None), (NoAnswer(), steps.PAUSE)])
async def test_a_sync_without_an_answer_stays_due(
    rig: Rig, error: Exception, again: float | None
) -> None:
    chat = rig.chat()
    rig.bale.messages_since.side_effect = error
    assert await rig.bridge._sync(chat.id) == again
    assert rig.read(chat).dirty


# ---- topics ----


async def test_a_chat_without_a_question_gets_no_topic(rig: Rig) -> None:
    quiet = rig.store.discover(SARA, 1, incoming=False)
    assert await rig.bridge._panel(quiet.id) is None
    assert await rig.bridge._panel(999) is None
    rig.telegram.create_topic.assert_not_called()


async def test_an_excluded_person_is_not_even_looked_up(rig: Rig) -> None:
    chat = rig.chat(OMID, state="new")
    await rig.bridge._panel(chat.id)
    assert rig.read(chat).state == "excluded"
    rig.bale.describe.assert_not_called()
    rig.telegram.create_topic.assert_not_called()


async def test_a_panel_moves_to_a_new_topic_if_the_old_one_is_gone(rig: Rig) -> None:
    chat = rig.chat()
    rig.telegram.send_text.side_effect = [GONE, 77]
    assert await rig.bridge._panel(chat.id) is None
    assert (rig.read(chat).topic_id, rig.read(chat).panel_id) == (6, 77)
    rig.telegram.create_topic.assert_awaited_once()


async def test_a_deletion_is_tried_again_after_a_block(rig: Rig) -> None:
    chat = rig.chat()
    assert rig.store.delete_topic(chat.id)
    rig.telegram.delete_topic.side_effect = BLOCKED
    assert await rig.bridge._remove_topic(TOPIC) == 60
    assert rig.store.topics_to_delete() == [TOPIC] and not rig.store.deletion_refused(TOPIC)


# ---- Bale to Telegram ----


@pytest.mark.parametrize("waiting", [True, False])
async def test_a_delivery_without_a_topic_starts_the_panel_once(rig: Rig, waiting: bool) -> None:
    chat = rig.chat()
    rig.arrive(chat, Content("text", "hi"))
    rig.store.forget_topic(chat.id, TOPIC)
    rig.bridge.panels.waiting = Mock(return_value=waiting)
    assert await rig.bridge._deliver(chat.id) is None
    assert rig.bridge.panels.kick.called is not waiting


async def test_a_blocked_bot_keeps_the_queue(rig: Rig) -> None:
    chat = rig.chat()
    bale_id = rig.arrive(chat, Content("text", "hi"))
    rig.telegram.send_text.side_effect = BLOCKED
    assert await rig.bridge._deliver(chat.id) == 60
    item = rig.store.next_queued(chat.id)
    assert item and item.bale_id == bale_id


@pytest.mark.parametrize("error", [NotConnected(), NoAnswer()])
async def test_a_download_cut_off_by_an_outage_does_not_count(rig: Rig, error: Exception) -> None:
    chat = rig.chat()
    rig.arrive(chat, Content("media", "", Media("file", 7, 8, 4)))

    async def cut(*_: object) -> None:
        rig.bale.online = False
        raise error

    rig.bale.download.side_effect = cut
    assert await rig.bridge._deliver(chat.id) is None
    item = rig.store.next_queued(chat.id)
    assert item and item.attempts == 0


async def test_a_photo_over_telegrams_limit_is_sent_as_a_file(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(steps, "PHOTO_LIMIT", 3)
    chat = rig.chat()
    rig.arrive(chat, Content("media", "", Media("photo", 7, 8, 4, "a.jpg", "image/jpeg")))
    rig.bale.download.side_effect = lambda media, path: path.write_bytes(b"four")
    assert await rig.bridge._deliver(chat.id) is None
    assert rig.telegram.send_media.await_args.args[0] == "file"
    assert rig.store.next_queued(chat.id) is None


@pytest.mark.parametrize(
    ("media", "name"),
    [
        (Media("voice", 7, 8, name="note"), "note.ogg"),
        (Media("voice", 7, 8, name="note.oga"), "note.oga"),
        (Media("photo", 7, 8, name=" .. "), "photo.jpg"),
        (Media("file", 7, 8, name="../a:b"), "_a_b"),
    ],
)
def test_file_names_are_safe_and_complete(media: Media, name: str) -> None:
    assert steps._file_name(media) == name


# ---- reactions ----


async def test_a_final_refusal_of_reactions_is_not_asked_again(rig: Rig) -> None:
    chat = rig.chat()
    rig.bridge._reacted[chat.id] = {rig.show(chat): 1}
    rig.bale.reactions.side_effect = FINAL
    assert await rig.bridge._react(chat.id) is None
    assert rig.bridge._reacted == {}


@pytest.mark.parametrize(
    ("error", "again"), [(NotConnected(), None), (NoAnswer(), steps.PAUSE), (BUSY, steps.PAUSE)]
)
async def test_a_check_for_reactions_without_an_answer_stays_due(
    rig: Rig, error: Exception, again: float | None
) -> None:
    chat = rig.chat()
    rig.bridge._reacted[chat.id] = {rig.show(chat): 1}
    rig.bridge._recheck[chat.id] = True
    rig.bale.reactions.side_effect = error
    assert await rig.bridge._react(chat.id) == again
    assert rig.bridge._reacted[chat.id] == {11: 1} and rig.bridge._recheck[chat.id] is True


async def test_reactions_to_an_unknown_message_are_left_out(rig: Rig) -> None:
    chat = rig.chat()
    rig.bridge._reacted[chat.id] = {rig.show(chat): 1}
    rig.bale.reactions.return_value = {99: [Reaction("❤", 1)], 11: [Reaction("🔥", 1)]}
    rig.bale.reactors.return_value = [SARA.id]
    assert await rig.bridge._react(chat.id) is None
    assert rig.store.reactions(chat.id, 99) == []
    assert rig.store.reactions(chat.id, 11) == [Chip("🔥", 1, ["Sara"])]


@pytest.mark.parametrize(("error", "again"), [(GONE, None), (BLOCKED, 60)])
async def test_reactions_that_telegram_does_not_take_are_kept(
    rig: Rig, error: Exception, again: float | None
) -> None:
    chat = rig.chat()
    rig.store.save_reactions(chat.id, rig.show(chat), [Chip("❤", 1, ["Sara"])])
    rig.telegram.edit_buttons.side_effect = error
    assert await rig.bridge._react(chat.id) == again
    assert rig.store.reactions_at(40) == [], "they still count as not shown"
    assert (rig.read(chat).topic_id is None) is (error is GONE)
    assert rig.bridge.panels.kick.called is (error is GONE)


async def test_a_reaction_taken_back_needs_no_reply_to_delete(rig: Rig) -> None:
    chat = rig.chat()
    rig.store.mark_sent(rig.write(chat), now_ms(), ME)
    rig.store.save_reactions(chat.id, 21, [Chip("❤", 1, ["Sara"])])
    (item,) = rig.store.reactions_to_show(chat)
    rig.store.reactions_shown(chat.id, item, None)  # Telegram refused the reply
    rig.store.save_reactions(chat.id, 21, [])
    assert await rig.bridge._react(chat.id) is None
    rig.telegram.delete.assert_not_called()
    assert rig.store.reactions_to_show(chat) == []


# ---- Telegram to Bale ----


async def test_nothing_is_sent_before_the_decisions_are_read(rig: Rig) -> None:
    chat = rig.chat()
    outbox_id = rig.write(chat)
    rig.bridge._current = False
    assert await rig.bridge._send(chat.id) is None
    rig.bale.send.assert_not_called()
    assert rig.item(outbox_id).state == "queued"


async def test_a_message_says_that_it_waits_for_bale(rig: Rig) -> None:
    chat = rig.chat()
    outbox_id = rig.write(chat)
    rig.bale.online = False
    assert await rig.bridge._send(chat.id) is None
    assert rig.item(outbox_id).show == "waiting"
    rig.bridge.statuses.kick.assert_called_once_with(outbox_id)


async def test_an_answer_to_a_message_that_never_arrived_is_not_sent(rig: Rig) -> None:
    chat = rig.chat()
    outbox_id = rig.write(chat, reply_to=59)
    assert await rig.bridge._send(chat.id) is None
    rig.bale.send.assert_not_called()
    item = rig.item(outbox_id)
    assert item.state == "failed" and "did not reach Bale" in item.error


async def test_opting_out_during_an_upload_stops_the_send(rig: Rig) -> None:
    chat = rig.chat()
    outbox_id = rig.write(chat, FILE)

    async def upload(*_: object) -> Media:
        rig.store._run("UPDATE conversations SET state = 'ignored'")  # the row outlives it
        return Media("file", 7, 8, 4, "a.txt", "text/plain")

    rig.bale.upload.side_effect = upload
    assert await rig.bridge._send(chat.id) is None
    rig.bale.send.assert_not_called()
    item = rig.item(outbox_id)
    assert item.state == "cancelled" and "turned off" in item.error


async def test_a_busy_bale_leaves_a_send_in_doubt(rig: Rig) -> None:
    chat = rig.chat()
    outbox_id = rig.write(chat)
    rig.bale.send.side_effect = BUSY
    assert await rig.bridge._send(chat.id) == steps._backoff(0)
    item = rig.item(outbox_id)
    assert (item.state, item.show, item.attempts) == ("uncertain", "checking", 1)


async def test_a_check_waits_for_the_connection(rig: Rig) -> None:
    chat = rig.chat()
    outbox_id = rig.doubt(chat)
    rig.bale.find_message.side_effect = NotConnected
    assert await rig.bridge._send(chat.id) is None
    assert rig.item(outbox_id).state == "uncertain"


async def test_a_closed_history_leaves_the_doubt_to_the_owner(rig: Rig) -> None:
    chat = rig.chat()
    outbox_id = rig.doubt(chat)
    rig.bale.find_message.side_effect = FINAL
    assert await rig.bridge._send(chat.id) is None
    rig.bale.send.assert_not_called()
    item = rig.item(outbox_id)
    assert item.state == "failed" and "may already have it" in item.error


async def test_a_message_is_not_tried_forever(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(steps, "SETTLE", 0)
    monkeypatch.setattr(steps, "MAX_TRIES", 1)
    chat = rig.chat()
    outbox_id = rig.doubt(chat)
    rig.bale.find_message.return_value = None
    assert await rig.bridge._send(chat.id) is None
    rig.bale.send.assert_not_called()
    item = rig.item(outbox_id)
    assert item.state == "failed" and "several tries" in item.error


async def test_a_second_try_uses_the_first_upload(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(steps, "SETTLE", 0)
    chat = rig.chat()
    outbox_id = rig.doubt(chat, FILE)
    rig.store.save_upload(rig.item(outbox_id), Media("file", 7, 8, 4, "a.txt", "text/plain"))
    rig.bale.find_message.return_value = None
    rig.bale.send.return_value = now_ms()
    assert await rig.bridge._send(chat.id) is None
    rig.telegram.download.assert_not_called()
    rig.bale.upload.assert_not_called()
    assert rig.bale.send.await_args.args[3].document.file_id == 7
    assert rig.item(outbox_id).state == "sent"


@pytest.mark.parametrize(
    ("side", "error", "state", "reason"),
    [
        ("bale", NotConnected(), "queued", ""),
        ("bale", FINAL, "failed", "Bale refused the file: PermissionDenied"),
        ("telegram", TelegramError(400, "file is too big"), "failed", "did not hand over"),
    ],
)
async def test_a_file_that_cannot_be_moved(
    rig: Rig, side: str, error: Exception, state: str, reason: str
) -> None:
    chat = rig.chat()
    outbox_id = rig.write(chat, FILE)
    step = rig.bale.upload if side == "bale" else rig.telegram.download
    step.side_effect = error
    assert await rig.bridge._send(chat.id) is None
    rig.bale.send.assert_not_called()
    item = rig.item(outbox_id)
    assert item.state == state and reason in item.error
    assert json.loads(item.file or "") == FILE


# ---- read marks ----


@pytest.mark.parametrize(("error", "again"), [(NotConnected(), None), (NoAnswer(), 10)])
async def test_a_read_mark_without_an_answer_stays_due(
    rig: Rig, error: Exception, again: float | None
) -> None:
    chat = rig.chat()
    rig.show(chat)
    assert rig.store.want_read(chat.id)
    rig.bale.mark_read.side_effect = error
    assert await rig.bridge._read(chat.id) == again
    assert rig.read(chat).read_wanted


async def test_a_refused_read_mark_is_reported(rig: Rig) -> None:
    chat = rig.chat()
    rig.show(chat)
    assert rig.store.want_read(chat.id)
    rig.bale.mark_read.side_effect = FINAL
    assert await rig.bridge._read(chat.id) is None
    await rig.background()
    assert (rig.read(chat).read_wanted, rig.read(chat).read_done) == (0, 0)
    assert "did not accept the read mark" in rig.telegram.send_text.await_args.args[0]
    rig.bale.mark_read.reset_mock()
    assert await rig.bridge._read(chat.id) is None, "nothing is wanted any more"
    rig.bale.mark_read.assert_not_called()
