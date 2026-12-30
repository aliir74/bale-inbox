"""Decisions, failures and retries that meet in the middle of something."""

from __future__ import annotations

import asyncio
import time

import pytest
from conftest import World, eventually
from fake_bale import FAMILY, ME, OMID, SARA, Stored, document, text
from fake_telegram import OWNER
from pb import pb

from bale_inbox import bridge, lanes, store
from bale_inbox.bale.wire import Message
from bale_inbox.intake import Intake
from bale_inbox.store import Store

SECRET = "SECRET-BODY"


async def bale_down(world: World) -> None:
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)


async def ignore(world: World, name: str = "Sara") -> None:
    world.telegram.press(world.telegram.panel(name), "Stop")
    await eventually(lambda: world.telegram.panel(name).text.startswith("Ignored"))


async def resync(world: World, name: str = "Sara") -> None:
    world.telegram.press(world.telegram.panel(name), "Sync from now on")
    await eventually(lambda: world.telegram.panel(name).text.startswith("Synced"))
    world.later(3)


def said(world: World) -> list[str]:
    return [m.text for m in world.telegram.shown.values()]


def stored_texts(world: World) -> list[str]:
    """Message content that is in the database right now."""
    return [r[0] for r in world.store._all("SELECT payload FROM messages WHERE payload NOT NULL")]


def edit(world: World, topic: int, message_id: int, **content) -> None:
    message = world.telegram.message(topic, **content) | {"message_id": message_id}
    world.telegram.feed(edited_message=message)


# ---- decisions against work in progress ----


async def test_opting_out_stops_a_message_held_by_the_rate_limit(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    hold = world.hold()
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: hold.waiting)
    world.telegram.send(topic, "/ignore")
    await eventually(lambda: world.store.by_topic(topic).state == "ignored")
    hold.release()
    await world.delivered()
    assert SECRET not in world.telegram.everything()


async def test_opting_out_ends_a_send_in_doubt(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_requests = 1
    world.telegram.send(topic, "before ignore")
    await eventually(lambda: any("Checking" in n.text for n in world.telegram.notes()))
    await ignore(world)
    await resync(world)
    await eventually(lambda: any("⚠️" in n.text for n in world.telegram.notes()))
    await world.quiet(0.8)
    assert world.bale.sends == [] and world.store.counts()["to_bale"] == 0


async def test_opting_out_ends_failed_sends_and_their_buttons(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.refuse = (7, "PermissionDenied")
    sent = world.telegram.send(topic, "before ignore")
    note = (await eventually(world.telegram.notes))[0]
    retry = note.buttons[0][0]["callback_data"]
    await ignore(world)
    await resync(world)
    world.bale.refuse = None
    assert world.store.outgoing_by_telegram(sent).text == ""
    world.telegram.press_data(note.id, topic, retry)
    await eventually(lambda: "This button is out of date." in world.telegram.answers)
    await world.quiet()
    assert world.bale.sends == []


async def test_an_expired_message_button_is_replaced(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.refuse = (7, "PermissionDenied")
    world.telegram.send(topic, "again")
    note = (await eventually(world.telegram.notes))[0]
    await eventually(lambda: world.store.outgoing_by_telegram(note.reply_to).note_id == note.id)
    world.bale.refuse = None
    world.telegram.press(note, "Try again", date=0)
    await eventually(lambda: any("expired" in a for a in world.telegram.answers))
    fresh = await eventually(lambda: [n for n in world.telegram.notes() if n.id != note.id])
    assert world.bale.sends == []
    world.telegram.press(fresh[0], "Try again", message_thread_id=topic + 1)
    await eventually(lambda: "This button is out of date." in world.telegram.answers)
    world.telegram.press(fresh[0], "Try again")
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "again"])


async def test_decisions_made_while_stopped_come_first(world):
    await world.start()
    sara = await world.sync(SARA, "Sara")
    omid = await world.sync(OMID, "Omid")
    await bale_down(world)
    world.telegram.send(sara, "cancel me")
    note = (await eventually(world.telegram.notes))[0]
    await eventually(lambda: world.store.outgoing_by_telegram(note.reply_to).note_id == note.id)
    await world.stop()
    world.telegram.press(note, "Cancel")
    world.telegram.send(omid, "/ignore")
    await world.bale.write(OMID, OMID.id, SECRET)
    world.bale.down = False
    world.telegram.poll_delay = 0.4
    await world.start(wait=False)
    await eventually(lambda: any("You cancelled it" in n.text for n in world.telegram.notes()))
    await eventually(lambda: world.telegram.panel("Omid").text.startswith("Ignored"))
    await world.quiet()
    assert world.bale.sends == [] and SECRET not in world.telegram.everything()


async def test_ignore_while_stopped_drops_a_waiting_delivery(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.down = True
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: "sendMessage" in world.telegram.missed)
    await world.stop()
    world.telegram.down = False
    world.telegram.send(topic, "/ignore")
    world.telegram.poll_delay = 0.4
    await world.start(wait=False)
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_decisions_made_during_an_outage_come_first(world):
    """Bale can be back before the bridge has read what the owner did meanwhile."""
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await bale_down(world)
    world.telegram.send(topic, "cancel me")
    note = (await eventually(world.telegram.notes))[0]
    await eventually(lambda: world.store.outgoing_by_telegram(note.reply_to).note_id == note.id)
    world.telegram.poll_delay = 0.4
    await asyncio.sleep(0.6)  # a poll is under way when the button is pressed
    world.telegram.press(note, "Cancel")
    world.bale.down = False
    await eventually(lambda: any("You cancelled it" in n.text for n in world.telegram.notes()))
    await world.quiet()
    assert world.bale.sends == []


@pytest.mark.parametrize("state", ["pending", "enabled"])
async def test_a_later_exclusion_applies_to_known_chats(world, state):
    await world.start()
    if state == "enabled":
        await world.sync(SARA, "Sara")
    else:
        await world.bale.write(SARA, SARA.id, "hello")
        await eventually(lambda: world.telegram.panel("Sara"))
    old = world.telegram.panel("Sara")
    button = old.buttons[0][0]["callback_data"]
    await world.stop()
    world.options = {"excluded_users": frozenset({SARA.id})}
    await world.start()
    world.telegram.press_data(old.id, old.topic, button)
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: "This button is out of date." in world.telegram.answers)
    await eventually(lambda: "never synced" in world.telegram.shown[old.id].text)
    world.telegram.send(old.topic, "/sync")
    await eventually(lambda: "This chat is excluded in the settings." in said(world))
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_an_edit_cannot_turn_a_waiting_message_into_a_command(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await bale_down(world)
    waiting = world.telegram.send(topic, "at 5")
    await eventually(world.telegram.notes)
    edit(world, topic, waiting, text="/secret")
    await eventually(lambda: any("commands" in n.text for n in world.telegram.notes()))
    world.bale.down = False
    await eventually(lambda: world.user.online)
    await world.quiet()
    assert world.bale.sends == []


async def test_an_edit_during_an_upload_sends_the_new_file(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.files |= {"old": b"old file", "new": b"new file"}
    upload = world.bale.gates["GetNasimFileUploadUrl"] = asyncio.Event()
    old = {"file_id": "old", "file_size": 8, "file_name": "old.txt"}
    message = world.telegram.message(topic, document=old, caption="old")
    world.telegram.feed(message=message)
    await eventually(lambda: "GetNasimFileUploadUrl" in world.bale.requests)
    new = {"file_id": "new", "file_size": 8, "file_name": "new.txt"}
    edit(world, topic, message["message_id"], document=new, caption="new")
    await eventually(lambda: world.store.outgoing_by_telegram(message["message_id"]).text == "new")
    upload.set()
    await eventually(lambda: world.bale.texts(SARA)[1:] == ["<new.txt> new"])
    sent = Message(world.bale.chats[SARA][-1].content).sub(4)
    assert world.bale.files[sent.int(1)] == b"new file"


async def test_a_quote_does_not_reveal_an_ignored_message(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await ignore(world)
    private = await world.bale.write(SARA, SARA.id, SECRET)
    await resync(world)
    hold = world.hold()
    await world.bale.write(SARA, SARA.id, "about that", quote=private)
    assert SECRET not in str(await eventually(lambda: stored_texts(world)))
    hold.release()
    await eventually(lambda: "about that" in world.telegram.chat("Sara")[-1])
    assert "only on Bale" in world.telegram.chat("Sara")[-1]
    assert SECRET not in world.telegram.everything()


async def test_a_caption_that_looks_like_a_command_stays_here(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.files["f"] = b"file"
    file = {"file_id": "f", "file_size": 4, "file_name": "a.txt"}
    world.telegram.feed(message=world.telegram.message(topic, document=file, caption="/secret"))
    await eventually(lambda: len(world.telegram.notes()) == 1)
    await bale_down(world)
    message = world.telegram.message(topic, document=file, caption="fine")
    world.telegram.feed(message=message)
    await eventually(lambda: len(world.telegram.notes()) == 2)
    edit(world, topic, message["message_id"], document=file, caption="/secret")
    await eventually(lambda: sum("commands" in n.text for n in world.telegram.notes()) == 2)
    world.bale.down = False
    await eventually(lambda: world.user.online)
    await world.quiet()
    assert world.bale.sends == []


async def test_a_waiting_delivery_stops_until_the_decisions_are_read(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    hold = world.hold()
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: hold.waiting)
    reading = asyncio.Event()
    world.telegram.gates += [("getUpdates", reading)] * 50
    await world.bale.disconnect()
    await eventually(lambda: not world.bridge._current)
    world.telegram.send(topic, "/ignore")
    hold.release()  # its turn comes before the decision is read
    await world.delivered()
    reading.set()
    await eventually(lambda: world.store.by_topic(topic).state == "ignored")
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_an_upload_is_not_sent_until_the_decisions_are_read(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.files["f"] = b"file"
    upload = world.bale.gates["GetNasimFileUploadUrl"] = asyncio.Event()
    file = {"file_id": "f", "file_size": 4, "file_name": "a.txt"}
    world.telegram.feed(message=world.telegram.message(topic, document=file))
    await eventually(lambda: "GetNasimFileUploadUrl" in world.bale.requests)
    world.telegram.down = True
    world.telegram.feed()  # ends the poll under way, and the next one fails
    await eventually(lambda: not world.bridge._current)
    world.telegram.send(topic, "/ignore")
    upload.set()
    await eventually(lambda: world.bale.files)
    await world.quiet()
    world.telegram.down = False
    await eventually(lambda: world.store.by_topic(topic).state == "ignored")
    await world.quiet()
    assert world.bale.sends == []


async def test_a_failed_download_stores_nothing_after_ignore(world, monkeypatch):
    monkeypatch.setattr(bridge, "UPLOAD_LIMIT", 10)
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.files[7] = b"x" * 20  # more than Bale says
    download = world.bale.gates["GetNasimFileUrl"] = asyncio.Event()
    await world.bale.write(SARA, SARA.id, document(7, "a.txt", "text/plain", 5, None, SECRET))
    await eventually(lambda: "GetNasimFileUrl" in world.bale.requests)
    await ignore(world)
    download.set()
    await world.quiet()
    assert stored_texts(world) == [] and SECRET not in world.telegram.everything()


# ---- proof before a second send ----


async def test_a_sent_message_is_found_even_on_a_page_border(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_answers = 1
    world.bale.push = False
    message = world.telegram.send(topic, "once")
    await eventually(lambda: world.bale.sends)
    sent = world.bale.chats[SARA][-1]
    for number in range(20):  # exactly one page, whose oldest message has the same date
        date = sent.date + number * 1000
        world.bale.chats[SARA].append(
            Stored(7 * 10**15 + number, SARA.id, date, pb(text(f"n{number}")))
        )
    world.bale.clock = sent.date + 60_000
    await eventually(lambda: world.telegram.reactions.get(message) == "👍", 15)
    await world.quiet()
    assert len(world.bale.sends) == 1


async def test_history_that_cannot_be_paged_is_no_proof(world):
    """Bale pages by date, so a full page of one date hides everything before it."""
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_answers = 1
    world.bale.push = False
    world.telegram.send(topic, "once")
    await eventually(lambda: world.bale.sends)
    sent = world.bale.chats[SARA][-1]
    for number in range(60):
        world.bale.chats[SARA].append(
            Stored(7 * 10**15 + number, SARA.id, sent.date, pb(text(f"n{number}")))
        )
    await eventually(
        lambda: any("Check the chat in Bale" in n.text for n in world.telegram.notes())
    )
    await world.quiet(0.8)
    assert len(world.bale.sends) == 1


async def test_waiting_time_starts_when_the_attempt_ends(world, monkeypatch):
    """Bale can accept a message just before the request times out."""
    monkeypatch.setattr(bridge, "_backoff", lambda tries: 0.1)
    now = int(time.time() * 1000)  # moves only when the test says so
    for module in (bridge, store):
        monkeypatch.setattr(module, "now_ms", lambda: now)
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.push = False
    world.bale.lose_answers = 1
    send, find, looks = world.user.send, world.user.find_message, []

    async def slow(peer, chat_type, message_id, *rest):
        nonlocal now
        world.bale.hidden = {message_id}
        try:
            return await send(peer, chat_type, message_id, *rest)
        finally:
            now += 60_000

    async def look(*args):
        looks.append(await find(*args))
        world.bale.hidden = set()  # history shows it from the next look on
        return looks[-1]

    monkeypatch.setattr(world.user, "send", slow)
    monkeypatch.setattr(world.user, "find_message", look)
    message = world.telegram.send(topic, "once")
    await eventually(lambda: world.telegram.reactions.get(message) == "👍", 15)
    assert len(world.bale.sends) == 1
    assert looks[0] is None and looks[-1] is not None


async def test_an_unanswered_check_does_not_block_a_new_decision(world, monkeypatch):
    monkeypatch.setattr(bridge, "_backoff", lambda tries: 0.05)
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_requests = 1
    world.bale.refuse_history[SARA] = (14, "Unavailable")
    world.telegram.send(topic, "before ignore")
    await eventually(lambda: any("Checking" in n.text for n in world.telegram.notes()))
    await ignore(world)
    await resync(world)
    world.telegram.send(topic, "after sync")
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "after sync"])
    await eventually(lambda: any("⚠️" in n.text for n in world.telegram.notes()))


async def test_late_history_does_not_cause_a_second_send(world, monkeypatch):
    monkeypatch.setattr(bridge, "_backoff", lambda tries: 0.1)
    monkeypatch.setattr(bridge, "SETTLE", 60)
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.push = False
    world.bale.lose_answers = 1
    # Hide the stored message for exactly one lookup. Advance the retry
    # without depending on the test process waking up before SETTLE.
    send, find = world.user.send, world.user.find_message
    postpone = world.bridge._check_later
    lookups = []

    async def hidden_send(peer, chat_type, message_id, *rest):
        # Background sync also reads history, including during reconnect.
        world.bale.hidden.add(message_id)
        return await send(peer, chat_type, message_id, *rest)

    async def delayed_history(peer, message_id, since):
        if lookups:
            world.bale.hidden.discard(message_id)
        result = await find(peer, message_id, since)
        lookups.append(result)
        return result

    monkeypatch.setattr(world.user, "send", hidden_send)

    def retry_soon(item, delay):
        assert 0 < delay <= bridge.SETTLE
        postpone(item, 0.01)

    monkeypatch.setattr(world.user, "find_message", delayed_history)
    monkeypatch.setattr(world.bridge, "_check_later", retry_soon)
    message = world.telegram.send(topic, "once")
    await eventually(lambda: world.telegram.reactions.get(message) == "👍", 15)
    await eventually(lambda: len(lookups) == 2, 15)
    assert len(lookups) == 2 and lookups[0] is None and lookups[1] is not None
    assert len(world.bale.sends) == 1


async def test_failed_checks_do_not_use_up_the_tries(world, monkeypatch):
    monkeypatch.setattr(bridge, "_backoff", lambda tries: 0.03)
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_requests = 1
    world.bale.refuse_history[SARA] = (14, "Unavailable")
    world.telegram.send(topic, "patience")
    await eventually(lambda: world.bale.requests.count("LoadHistory") > 15)
    world.bale.refuse_history.clear()
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "patience"])


async def test_an_empty_answer_is_not_a_success(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.empty_answers = 1
    message = world.telegram.send(topic, "really")
    await eventually(lambda: any("Checking" in n.text for n in world.telegram.notes()))
    await eventually(lambda: world.telegram.reactions.get(message) == "👍", 15)
    assert world.bale.texts(SARA) == ["hello", "really"]


# ---- nothing incoming is lost or repeated ----


async def test_an_own_newer_message_does_not_hide_a_missed_one(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.push = False
    await world.bale.write(SARA, SARA.id, "missed")
    message = world.telegram.send(topic, "newer")
    await eventually(lambda: world.telegram.reactions.get(message) == "👍")
    await world.restart()
    await eventually(lambda: world.telegram.chat("Sara") == ["hello", "missed"])


async def test_a_message_that_history_shows_late_still_arrives(world, monkeypatch):
    await world.start()
    await world.sync(SARA, "Sara")
    late = Stored(8 * 10**15, SARA.id, world.bale.tick(), pb(text("late")))
    world.bale.clock += 600_000
    await world.bale.write(SARA, SARA.id, "newer")
    await eventually(lambda: "newer" in world.telegram.chat("Sara"))
    world.bale.chats[SARA].insert(1, late)
    await world.bale.announce(SARA, late)
    await eventually(lambda: "late" in world.telegram.chat("Sara"))


async def test_a_late_message_that_was_not_announced_still_arrives(world):
    await world.start()
    await world.sync(SARA, "Sara")
    late = await world.bale.write(SARA, SARA.id, "late", announce=False)
    world.bale.hidden = {late.id}
    await world.bale.write(SARA, SARA.id, "newer")
    await eventually(lambda: "newer" in world.telegram.chat("Sara"))
    world.bale.hidden = set()
    await world.bale.write(SARA, SARA.id, "newest")
    await eventually(lambda: world.telegram.chat("Sara") == ["hello", "newer", "late", "newest"])


async def test_a_failed_panel_does_not_strand_waiting_messages(world):
    await world.start()
    world.telegram.delete_topic(await world.sync(SARA, "Sara"))
    world.telegram.fail_after = 1  # the delivery finds no topic, then the new panel fails
    await world.bale.write(SARA, SARA.id, "waiting")
    await eventually(lambda: "waiting" in world.telegram.chat("Sara"))


async def test_a_long_message_continues_where_it_stopped(world):
    await world.start()
    await world.sync(FAMILY, "Family")
    body = "".join(f"line {number}\n" for number in range(1500))
    world.telegram.fail_after = 2
    await world.bale.write(FAMILY, OMID.id, body)
    parts = await eventually(
        lambda: (
            (found := world.telegram.chat("Family")[1:])
            and found[-1].endswith("line 1499\n")
            and found
        )
    )
    assert "".join(parts) == "Omid\n" + body and len(parts) > 3


async def test_a_long_caption_continues_after_its_photo(world):
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.files[7] = b"photo"
    body = "word " * 1500
    world.telegram.fail_after = 1
    await world.bale.write(
        SARA, SARA.id, document(7, "a.jpg", "image/jpeg", 5, {1: {1: 6, 2: 4}}, body)
    )
    parts = await eventually(
        lambda: len("".join(found := world.telegram.chat("Sara")[1:])) >= len(body) and found
    )
    assert parts[0] == "<photo>" and "".join(parts[1:]) == body


async def test_one_closed_chat_does_not_stop_the_sweep(world):
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.push = False
    await world.bale.write(SARA, SARA.id, "missed")
    await world.bale.write(FAMILY, OMID.id, "x")
    await world.bale.write(FAMILY, ME, "the newest is mine")
    world.bale.refuse_history[FAMILY] = (7, "PermissionDenied")
    await world.restart()
    await eventually(lambda: "missed" in world.telegram.chat("Sara"))


async def test_read_mark_stops_before_an_unseen_message(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    first = world.bale.chats[SARA][0]
    world._api._pacer.block(60)  # nothing new is shown from here on
    await world.bale.write(SARA, SARA.id, "unseen")
    await eventually(lambda: world.store.counts()["to_telegram"] == 1)
    chat = world.store.by_topic(topic)
    outbox_id = world.store.enqueue(chat, 9999, 6 * 10**15, "newer", None, None, "seen")
    world.bridge.sends.kick(chat.id)
    await eventually(lambda: world.store.outgoing(outbox_id).state == "sent")
    assert world.store.want_read(chat.id)
    assert world.store.conversation(chat.id).read_wanted == first.date


# ---- Telegram behaving oddly ----


async def test_a_message_outside_every_topic_is_taken_back(world):
    await world.start()
    world.telegram.delete_topic(await world.sync(SARA, "Sara"))
    world.telegram.unfiled = 1
    await world.bale.write(SARA, SARA.id, "for Sara's topic only")
    await eventually(lambda: "for Sara's topic only" in world.telegram.chat("Sara"))
    assert all(m.topic in world.telegram.topics for m in world.telegram.shown.values())


@pytest.mark.parametrize(
    ("status", "shown"), [(413, "[Telegram could not show"), (502, "<document>")]
)
async def test_an_error_page_does_not_block_the_chat(world, status, shown):
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.files[7] = b"file"
    world.telegram.proxy_error = status
    await world.bale.write(SARA, SARA.id, document(7, "a.txt", "text/plain", 4, None))
    await world.bale.write(SARA, SARA.id, "next")
    await eventually(lambda: world.telegram.chat("Sara")[-1] == "next")
    assert world.telegram.chat("Sara")[1].startswith(shown)


async def test_topics_are_not_created_in_a_loop(world):
    await world.start()
    world.telegram.unfiled = 1000
    await world.bale.write(SARA, SARA.id, "hello")
    await eventually(lambda: world.telegram.unfiled < 1000)
    await world.bale.write(OMID, OMID.id, "hello")
    for _ in range(2):  # a reconnect starts all waiting work again
        world.bridge._current = False
        await world.bale.disconnect()
        await eventually(lambda: world.bridge._current and world.user.online)
    await world.quiet(0.8)
    assert len(world.telegram.topics) == 1


def test_backoff_never_overflows():
    assert lanes.backoff(5000, 60) == 60 and bridge._backoff(5000) == 300
    assert [lanes.backoff(n, 60) for n in (1, 2, 3)] == [2, 4, 8]


@pytest.mark.parametrize(
    "message",
    [
        {"from": {"id": OWNER}, "chat": {"id": OWNER, "type": "private"}, "text": "x"},
        {"message_id": 5, "from": {"id": OWNER}, "chat": "odd", "text": "x"},
        {"message_id": 5, "from": "odd", "chat": {"id": OWNER, "type": "private"}},
    ],
)
def test_a_malformed_update_never_blocks_the_queue(tmp_path, message):
    store = Store(tmp_path / "db")
    Intake(store, OWNER).handle({"update_id": 41, "message": message}, True)
    assert store.get("offset") == "42"
    store.close()
