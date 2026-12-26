"""Reactions of people on Bale, shown in Telegram."""

from __future__ import annotations

import asyncio
import sqlite3

import pytest
from conftest import eventually
from fake_bale import FAMILY, ME, OMID, SARA

from bale_inbox import bridge, store
from bale_inbox.store import Store


async def copied(world, peer, name: str, text: str):
    stored = await world.bale.write(peer, SARA.id, text)
    await eventually(lambda: any(text in line for line in world.telegram.chat(name)))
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
    await world.stop()
    world.bale.requests.clear()
    edits = world.telegram.calls.count("editMessageReplyMarkup")
    await world.start()
    await eventually(lambda: "GetMessagesReactions" in world.bale.requests)
    await world.quiet()
    assert "GetMessageReactionsList" not in world.bale.requests
    assert world.telegram.calls.count("editMessageReplyMarkup") == edits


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


async def test_a_tap_on_a_reaction_says_who_reacted(world, monkeypatch):
    people = {5000 + n: f"Person {n}" for n in range(5)}
    world.bale.names |= people
    await world.start()
    await world.sync(FAMILY, "Family")
    stored = await copied(world, FAMILY, "Family", "dinner")
    await world.bale.react(stored, "❤", *people)
    chips = await eventually(lambda: world.telegram.chips("dinner"))
    assert chips == ["❤ Person 0, Person 1, Person 2, +2"]
    shown = next(m for m in world.telegram.shown.values() if "dinner" in m.text)
    world.telegram.press(shown, "❤")
    await eventually(lambda: "❤ " + ", ".join(people.values()) in world.telegram.answers)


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
