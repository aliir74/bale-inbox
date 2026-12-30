"""Reactions of people on Bale, shown in Telegram."""

from __future__ import annotations

import asyncio
import sqlite3

import pytest
from conftest import eventually
from fake_bale import FAMILY, ME, OMID, SARA

from bale_inbox import bridge, render, store
from bale_inbox.store import Chip, Store
from bale_inbox.telegram import TEXT_LIMIT, utf16


async def copied(world, peer, name: str, text: str):
    stored = await world.bale.write(peer, SARA.id, text)
    await eventually(lambda: any(text in line for line in world.telegram.chat(name)))
    await world.delivered()  # Telegram has the copy a moment before the bridge records it
    return stored


def note(world, message_id: int):
    return next((m for m in world.telegram.shown.values() if m.reply_to == message_id), None)


async def test_a_reaction_appears_under_the_copy_with_the_name(world):
    await world.start()
    await world.sync(FAMILY, "Family")
    stored = await copied(world, FAMILY, "Family", "dinner")
    await world.bale.react(stored, "❤", OMID.id, ME)
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Omid, You"])
    await world.bale.react(stored, "😂", SARA.id)
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Omid, You", "😂 Sara"])


async def test_extra_spaces_in_names_are_not_shown(world):
    world.bale.names |= {OMID.id: "Omid  ", SARA.id: "Sara  Irani "}
    await world.start()
    await world.sync(SARA, "Sara Irani")
    stored = await copied(world, SARA, "Sara Irani", "dinner")
    await world.bale.react(stored, "❤", OMID.id, SARA.id)
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Omid, Sara Irani"])


async def test_someone_else_takes_over_a_reaction(world):
    await world.start()
    await world.sync(FAMILY, "Family")
    stored = await copied(world, FAMILY, "Family", "dinner")
    await world.bale.react(stored, "❤", OMID.id)
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Omid"])
    await world.bale.react(stored, "❤", SARA.id)  # the count stays the same
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Sara"])


async def test_a_reaction_taken_back_disappears(world):
    await world.start()
    await world.sync(SARA, "Sara")
    stored = await copied(world, SARA, "Sara", "photo day")
    await world.bale.react(stored, "❤", SARA.id)
    await eventually(lambda: world.telegram.chips("photo day") == ["❤ Sara"])
    await world.bale.react(stored, "❤")
    await eventually(lambda: world.telegram.chips("photo day") == [])


async def test_a_reaction_to_a_message_sent_from_telegram_is_a_silent_reply(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    sent = world.telegram.send(topic, "on my way")
    await eventually(lambda: world.telegram.reactions.get(sent) == "👍")
    stored = world.bale.chats[SARA][-1]
    await world.bale.react(stored, "🔥", SARA.id)
    shown = await eventually(lambda: note(world, sent))
    assert (shown.text, shown.topic, shown.silent) == ("🔥 Sara", topic, True)
    assert world.telegram.reactions[sent] == "👍", "the mark still says that Bale has it"
    await world.bale.react(stored, "❤", SARA.id)
    await eventually(lambda: set(note(world, sent).text.split("\n")) == {"🔥 Sara", "❤ Sara"})
    await world.bale.react(stored, "🔥")
    await world.bale.react(stored, "❤")
    await eventually(lambda: note(world, sent) is None)


async def test_reactions_from_an_outage_are_found_after_it(world):
    await world.start()
    await world.sync(SARA, "Sara")
    stored = await copied(world, SARA, "Sara", "photo day")
    await world.stop()
    await world.bale.react(stored, "❤", SARA.id, announce=False)
    await world.start()
    await eventually(lambda: world.telegram.chips("photo day") == ["❤ Sara"])


async def test_an_unchanged_reaction_is_not_asked_about_again(world):
    await world.start()
    await world.sync(SARA, "Sara")
    stored = await copied(world, SARA, "Sara", "photo day")
    await world.bale.react(stored, "❤", SARA.id)
    await eventually(lambda: world.telegram.chips("photo day") == ["❤ Sara"])
    world.bale.requests.clear()
    world.bridge._check_reactions()
    await eventually(lambda: "GetMessagesReactions" in world.bale.requests)
    await eventually(lambda: not world.bridge.reactions._running)
    assert "GetMessageReactionsList" not in world.bale.requests


async def test_a_reaction_that_changed_hands_during_an_outage_is_corrected(world):
    await world.start()
    await world.sync(FAMILY, "Family")
    stored = await copied(world, FAMILY, "Family", "dinner")
    await world.bale.react(stored, "❤", OMID.id)
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Omid"])
    await world.stop()
    await world.bale.react(stored, "❤", SARA.id, announce=False)
    await world.start()
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Sara"])


async def test_a_name_that_was_missing_is_filled_in_later(world):
    await world.start()
    await world.sync(FAMILY, "Family")
    stored = await copied(world, FAMILY, "Family", "dinner")
    world.bale.busy = ["LoadUsers"]
    await world.bale.react(stored, "❤", OMID.id)
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Unknown member"])
    world.bridge._check_reactions()
    await eventually(lambda: world.telegram.chips("dinner") == ["❤ Omid"])


async def test_ignore_stops_a_reaction_that_is_not_shown_yet(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    sent = world.telegram.send(topic, "on my way")
    await eventually(lambda: world.telegram.reactions.get(sent) == "👍")
    stored = world.bale.chats[SARA][-1]
    await world.bale.react(stored, "🔥", SARA.id)
    await eventually(lambda: note(world, sent))
    world.telegram.down = True  # the next change is known, but cannot be shown
    await world.bale.react(stored, "❤", SARA.id)
    await eventually(lambda: "editMessageText" in world.telegram.missed)
    chat = world.store.by_topic(topic).id
    world.store.ignore(chat)
    world.telegram.down = False
    world.bridge.panels.kick(chat)
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    await world.quiet()
    assert note(world, sent).text == "🔥 Sara"
    world.later(5)  # past the moment from which the chat is synced again
    world.telegram.press(world.telegram.panel("Sara"), "Sync from now on")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))
    await copied(world, SARA, "Sara", "back again")
    world.bridge._check_reactions()
    await world.quiet()
    assert note(world, sent).text == "🔥 Sara", "it is from before Ignore"


@pytest.mark.parametrize("change", ["edit", "delete"])
async def test_ignore_stops_a_change_that_waits_for_the_rate_limit(world, change):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    sent = world.telegram.send(topic, "on my way")
    await eventually(lambda: world.telegram.reactions.get(sent) == "👍")
    stored = world.bale.chats[SARA][-1]
    await world.bale.react(stored, "🔥", SARA.id)
    await eventually(lambda: note(world, sent))
    world.telegram.flood_changes = 1
    await world.bale.react(stored, "🔥", *([SARA.id, ME] if change == "edit" else []))
    await eventually(lambda: world.telegram.flood_changes == 0)
    world.store.ignore(world.store.by_topic(topic).id)
    await world.quiet(0.8)
    assert note(world, sent).text == "🔥 Sara"


async def test_reactions_that_telegram_refuses_do_not_hold_up_others(world, monkeypatch):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    monkeypatch.setattr(render, "reaction_text", lambda chips, limit=0: "")  # refused as empty
    sent = world.telegram.send(topic, "on my way")
    await eventually(lambda: world.telegram.reactions.get(sent) == "👍")
    own = world.bale.chats[SARA][-1]
    stored = await copied(world, SARA, "Sara", "photo day")
    await world.bale.react(own, "🔥", SARA.id, announce=False)
    await world.bale.react(stored, "❤", SARA.id, announce=False)
    world.bridge._check_reactions()
    await eventually(lambda: world.telegram.chips("photo day") == ["❤ Sara"])


def test_a_long_list_of_people_fits_in_one_message():
    crowd = [Chip(emoji, 60, ["A person with a name"] * 50) for emoji in "❤🔥👍😂"]
    for limit in (TEXT_LIMIT, 200):
        text = render.reaction_text(crowd, limit)
        assert utf16(text) <= limit
        assert [line[0] for line in text.split("\n")] == list("❤🔥👍😂")
        assert "A person with a name" in text and "+" in text


async def test_an_ignored_chat_shows_no_new_reactions(world):
    await world.start()
    await world.sync(SARA, "Sara")
    stored = await copied(world, SARA, "Sara", "photo day")
    world.telegram.press(world.telegram.panel("Sara"), "Stop syncing")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    world.bale.requests.clear()
    await world.bale.react(stored, "❤", SARA.id)
    await world.quiet()
    assert world.telegram.chips("photo day") == []
    assert "GetMessagesReactions" not in world.bale.requests


async def test_a_reaction_waits_until_telegram_answers_again(world):
    await world.start()
    await world.sync(SARA, "Sara")
    stored = await copied(world, SARA, "Sara", "photo day")
    world.telegram.down = True
    await world.bale.react(stored, "❤", SARA.id)
    await eventually(lambda: "editMessageReplyMarkup" in world.telegram.missed)
    world.telegram.down = False
    await eventually(lambda: world.telegram.chips("photo day") == ["❤ Sara"])


async def test_a_tap_on_a_reaction_says_who_reacted(world):
    people = {5000 + n: f"Person {n}" for n in range(5)}
    world.bale.names |= people
    await world.start()
    await world.sync(FAMILY, "Family")
    stored = await copied(world, FAMILY, "Family", "dinner")
    await world.bale.react(stored, "❤", *people)
    await world.bale.react(stored, "😂", OMID.id)
    expected = ["❤ Person 0, Person 1, Person 2, +2", "😂 Omid"]
    await eventually(lambda: world.telegram.chips("dinner") == expected)
    shown = next(m for m in world.telegram.shown.values() if "dinner" in m.text)
    world.telegram.press(shown, "❤")
    await eventually(lambda: "❤ " + ", ".join(people.values()) in world.telegram.answers)
    world.telegram.press(shown, "😂")
    await eventually(lambda: "😂 Omid" in world.telegram.answers)
    chat = world.store.by_topic(world.telegram.topic("Family")).id
    world.store.save_reactions(chat, stored.id, [Chip("😂", 1, ["Sara"])])  # not shown yet
    world.telegram.press(shown, "😂")
    await eventually(lambda: len(world.telegram.answers) >= 3 and not world.telegram.updates)
    assert "😂 Sara" not in world.telegram.answers, "the answer matches the button"


@pytest.mark.parametrize("asked", ["GetMessagesReactions", "GetMessageReactionsList"])
async def test_a_reaction_survives_a_lost_connection(world, monkeypatch, asked):
    monkeypatch.setattr(bridge, "PAUSE", 0.05)
    await world.start()
    await world.sync(SARA, "Sara")
    stored = await copied(world, SARA, "Sara", "photo day")
    gate = world.bale.gates[asked] = asyncio.Event()  # the request gets no answer in time
    world.bale.requests.clear()
    await world.bale.react(stored, "❤", SARA.id)
    await eventually(lambda: asked in world.bale.requests)
    del world.bale.gates[asked]
    disconnected = asyncio.create_task(world.bale.disconnect())
    await eventually(lambda: world.telegram.chips("photo day") == ["❤ Sara"])
    gate.set()  # or the fake server waits for this request when it closes
    await disconnected


def test_a_database_from_the_first_version_is_upgraded(tmp_path):
    path = tmp_path / "bridge.sqlite3"
    old = sqlite3.connect(path)
    old.executescript(store.SCHEMA.replace(store.REACTIONS, "") + "PRAGMA user_version = 1;")
    old.execute("INSERT INTO meta VALUES ('offset', '7')")
    old.commit()
    old.close()
    for _ in range(2):  # the second time it is a current database already
        upgraded = Store(path)
        assert upgraded.get("offset") == "7"
        assert upgraded.reactions(1, 1) == []
        upgraded.close()


@pytest.mark.parametrize("asked", ["GetMessagesReactions", "GetMessageReactionsList"])
async def test_a_reaction_is_read_again_when_bale_is_busy(world, asked):
    await world.start()
    await world.sync(SARA, "Sara")
    stored = await copied(world, SARA, "Sara", "photo day")
    world.bale.busy = [asked]
    await world.bale.react(stored, "❤", SARA.id)
    await eventually(lambda: world.telegram.chips("photo day") == ["❤ Sara"])


async def test_a_message_that_bale_refuses_does_not_hold_up_others(world):
    await world.start()
    await world.sync(SARA, "Sara")
    first, second, third = [await copied(world, SARA, "Sara", t) for t in ("one", "two", "three")]
    world.bale.secret = {second.id}
    for stored in (first, second, third):
        await world.bale.react(stored, "❤", SARA.id, announce=False)
    world.bridge._check_reactions()
    for text in ("one", "three"):
        await eventually(lambda text=text: world.telegram.chips(text) == ["❤ Sara"])
    assert world.telegram.chips("two") == []
