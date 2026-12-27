"""Nothing from a chat reaches Telegram, the database or the log before the owner says yes."""

from __future__ import annotations

import asyncio
import logging

import pytest
from conftest import eventually
from fake_bale import A_BOT, CHANNEL, FAMILY, ME, OFFICIAL, OMID, SARA, document

SECRET = "the-secret-body"


def on_disk(world) -> bytes:
    return b"".join(p.read_bytes() for p in world.dir.rglob("*") if p.is_file())


async def test_first_run_offers_no_old_chats(world):
    for peer in (SARA, OMID, FAMILY):
        await world.bale.write(peer, peer.id, "old")
    await world.start()
    await world.quiet()
    assert world.telegram.topics == {}
    await world.restart()
    await world.quiet()
    assert world.telegram.topics == {}


async def test_topics_get_telegrams_own_icons(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "hello")
    await world.bale.write(FAMILY, OMID.id, "hello")
    await eventually(lambda: world.telegram.icons == {"Sara": "💬", "Family": "🗣"})


@pytest.mark.parametrize(
    "trouble",
    [{"stock_icons": None}, {"stock_icons": ("🏠",)}, {"icons_down": True}, {"refuse_icon": True}],
)
async def test_a_topic_opens_without_an_icon_if_it_must(world, trouble):
    for name, value in trouble.items():
        setattr(world.telegram, name, value)
    await world.start()
    await world.bale.write(SARA, SARA.id, "hello")
    await eventually(lambda: world.telegram.panel("Sara"))
    assert world.telegram.icons == {}


async def test_nothing_leaks_before_the_choice(world, caplog):
    caplog.set_level(logging.DEBUG)
    await world.start()
    photo = document(1, f"{SECRET}.jpg", "image/jpeg", 3, {1: {1: 1, 2: 1}}, SECRET)
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.bale.write(SARA, SARA.id, photo)
    await eventually(lambda: world.telegram.panel("Sara"))
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    assert SECRET not in world.telegram.everything()
    assert SECRET.encode() not in on_disk(world)
    assert SECRET not in caplog.text
    assert "GetNasimFileUrl" not in world.bale.requests
    assert len(world.telegram.topics) == 1, "one question per chat"


async def test_yes_brings_waiting_messages_once(world):
    await world.start()
    for number in range(3):
        await world.bale.write(SARA, SARA.id, f"m{number}")
    await eventually(lambda: world.telegram.panel("Sara"))
    panel = world.telegram.panel("Sara")
    world.telegram.press(panel, "Sync")
    world.telegram.press(panel, "Sync")  # a double tap
    await eventually(lambda: world.telegram.chat("Sara") == ["m0", "m1", "m2"])
    await world.restart()
    await world.quiet()
    assert world.telegram.chat("Sara") == ["m0", "m1", "m2"]


async def test_catch_up_excludes_messages_from_before_the_bridge(world):
    await world.bale.write(SARA, SARA.id, "before")
    await world.start()
    await world.bale.write(SARA, ME, "own, before anyone wrote")
    await world.sync(SARA, "Sara", "after")
    await world.quiet()
    assert world.telegram.chat("Sara") == ["after"]
    assert "before" not in world.telegram.everything()


async def test_catch_up_is_limited(world):
    world.options = {"catch_up": 60}
    await world.start()
    for number in range(100):
        await world.bale.write(SARA, SARA.id, f"m{number}", announce=number == 0)
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    await eventually(lambda: "m99" in world.telegram.chat("Sara"))
    lines = [line for line in world.telegram.chat("Sara") if line.startswith("m")]
    assert lines == [f"m{n}" for n in range(40, 100)]
    assert any("Only the newest 60" in line for line in world.telegram.chat("Sara"))


async def test_ignored_chats_are_never_asked_about_again(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Ignore")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    count = len(world.telegram.shown)
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.restart()
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    assert len(world.telegram.shown) == count and len(world.telegram.topics) == 1
    assert SECRET not in world.telegram.everything()


async def test_the_choice_can_change(world):
    await world.start()
    topic = await world.sync(SARA, "Sara", "one")
    world.telegram.press(world.telegram.panel("Sara"), "Stop")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    world.telegram.press(world.telegram.panel("Sara"), "Sync from now on")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))
    world.later(3)
    await world.bale.write(SARA, SARA.id, "two")
    await eventually(lambda: world.telegram.chat("Sara") == ["one", "two"])
    assert SECRET not in world.telegram.everything()
    assert SECRET.encode() not in on_disk(world)
    assert world.telegram.topic("Sara") == topic


async def test_ignore_then_sync_leaves_the_first_message_on_bale(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Ignore")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync from now on")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_a_message_that_history_shows_after_sync_arrives_soon(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "one")
    await eventually(lambda: world.telegram.panel("Sara"))
    second = await world.bale.write(SARA, SARA.id, "two", announce=False)
    world.bale.hidden = {second.id}
    await world.bale.announce(SARA, second)
    await world.quiet(0.2)
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    await eventually(lambda: world.telegram.chat("Sara") == ["one"])
    world.bale.hidden = set()
    await eventually(lambda: world.telegram.chat("Sara") == ["one", "two"])


async def test_a_deleted_list_is_sent_again(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "one")
    await eventually(lambda: world.telegram.panel("Sara"))
    lists = lambda: [m for m in world.telegram.shown.values() if "✅ synced" in m.text]  # noqa: E731
    world.telegram.send(None, "/chats")
    old = (await eventually(lists))[0]
    await eventually(lambda: world.store.get("list_id") == str(old.id))
    del world.telegram.shown[old.id]
    world.telegram.press(old, "Sync: Sara", date=0)
    await eventually(lists)
    assert world.store.by_peer(SARA).state == "pending"


async def test_choice_by_command_and_from_the_list(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "one")
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.send(world.telegram.topic("Sara"), "/sync")
    await eventually(lambda: "one" in world.telegram.chat("Sara"))
    world.telegram.send(None, "/chats")
    find = lambda: next(m for m in world.telegram.shown.values() if "✅ synced" in m.text)  # noqa: E731
    await eventually(find)
    world.telegram.press(find(), "Stop: Sara")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    await eventually(lambda: find().buttons[0][0]["text"] == "Sync: Sara")


async def test_opting_out_while_history_loads_stores_nothing(world):
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.gates["LoadHistory"] = asyncio.Event()
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: world.bale.requests[-1] == "LoadHistory")
    world.telegram.press(world.telegram.panel("Sara"), "Stop")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    world.bale.gates["LoadHistory"].set()
    await world.quiet()
    assert SECRET not in world.telegram.everything()
    assert SECRET.encode() not in on_disk(world)


async def test_no_text_is_left_on_disk_after_delivery(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.write(SARA, SARA.id, SECRET)
    world.telegram.send(topic, "reply " + SECRET)
    await eventually(lambda: SECRET in world.telegram.chat("Sara"))
    await eventually(lambda: "reply " + SECRET in world.bale.texts(SARA))
    await eventually(
        lambda: world.store.counts()["to_bale"] + world.store.counts()["to_telegram"] == 0
    )
    assert SECRET.encode() not in on_disk(world)


async def test_opting_out_drops_what_is_still_queued(world):
    await world.start()
    await world.sync(SARA, "Sara")
    panel = world.telegram.panel("Sara")
    world.telegram.down = True
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: "sendMessage" in world.telegram.missed)
    assert world.store.counts()["to_telegram"] == 1
    world.store.ignore(world.store.by_topic(panel.topic).id)
    world.telegram.down = False
    await world.quiet()
    assert SECRET not in world.telegram.everything()
    assert SECRET.encode() not in on_disk(world)


async def test_bots_services_and_channels_are_never_offered(world):
    world.options = {"excluded_users": frozenset({OMID.id})}
    await world.start()
    for peer in (A_BOT, OFFICIAL, OMID):
        await world.bale.write(peer, peer.id, SECRET)
    await world.bale.write(CHANNEL, 2001, SECRET)
    await world.bale.write(FAMILY, 2001, {11: {1: "someone joined"}})  # a service notice
    await eventually(lambda: world.store.counts().get("excluded") == 4)
    await world.restart()
    await world.quiet()
    assert world.telegram.topics == {}


async def test_own_message_alone_does_not_ask(world):
    await world.start()
    await world.bale.write(SARA, ME, "I write first")
    await world.quiet()
    assert world.telegram.topics == {}


async def test_no_question_while_the_chat_cannot_be_classified(world, monkeypatch):
    async def silent(body, _):
        return {2: {}}

    await world.start()
    monkeypatch.setattr(world.bale, "_LoadUsers", silent)
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    assert world.telegram.topics == {}
    monkeypatch.undo()
    await eventually(lambda: world.telegram.panel("Sara"))


async def test_saved_messages_are_left_alone(world):
    await world.start()
    await world.bale.write(type(SARA)(1, ME), ME, SECRET)
    await world.quiet()
    assert world.telegram.topics == {}
