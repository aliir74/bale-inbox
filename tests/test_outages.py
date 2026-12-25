"""Lost connections, crashes and unanswered requests: nothing lost, nothing sent twice."""

from __future__ import annotations

import asyncio

import pytest
from conftest import eventually
from fake_bale import ME, OMID, SARA

from bale_inbox.bale.client import TooLong
from bale_inbox.store import Store


async def test_queue_while_bale_is_down(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    sent = [world.telegram.send(topic, f"q{n}") for n in range(3)]
    await eventually(lambda: len(world.telegram.notes()) == 3)
    assert all("Not sent yet" in note.text for note in world.telegram.notes())
    assert {note.reply_to for note in world.telegram.notes()} == set(sent)
    world.bale.down = False
    await eventually(lambda: world.bale.texts(SARA)[1:] == ["q0", "q1", "q2"])
    await eventually(lambda: not world.telegram.notes(), 5)
    assert [world.telegram.reactions[m] for m in sent] == ["👍"] * 3


async def test_queue_survives_a_restart(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    world.telegram.send(topic, "kept")
    await eventually(world.telegram.notes)
    await world.stop()
    await world.start(wait=False)
    await world.quiet()
    world.bale.down = False
    await eventually(lambda: world.bale.texts(SARA)[-1] == "kept")
    assert len(world.bale.sends) == 1


async def test_messages_missed_in_an_outage_arrive_in_order(world):
    await world.start()
    await world.sync(SARA, "Sara", "m0")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    for number in range(1, 80):
        await world.bale.write(SARA, SARA.id if number % 5 else ME, f"m{number}")
    world.bale.down = False
    await eventually(lambda: len(world.telegram.chat("Sara")) == 80)
    lines = [line.removeprefix("You, from Bale\n") for line in world.telegram.chat("Sara")]
    assert lines == [f"m{n}" for n in range(80)]


async def test_new_chat_during_an_outage_offers_all_its_messages(world):
    await world.start()
    await world.stop()
    await world.bale.write(SARA, SARA.id, "one")
    await world.bale.write(SARA, SARA.id, "two")
    await world.bale.write(OMID, OMID.id, "hi")
    await world.bale.write(OMID, ME, "answered on the phone")  # newest message is the owner's
    await world.start()
    await eventually(lambda: world.telegram.panel("Sara") and world.telegram.panel("Omid"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    world.telegram.press(world.telegram.panel("Omid"), "Sync")
    await eventually(lambda: world.telegram.chat("Sara") == ["one", "two"])
    await eventually(
        lambda: world.telegram.chat("Omid") == ["hi", "You, from Bale\nanswered on the phone"]
    )


async def test_push_before_the_sweep_does_not_hide_earlier_messages(world):
    await world.start()
    await world.stop()
    await world.bale.write(SARA, SARA.id, "during the outage")
    sweep = world.bale.gates["LoadDialogs"] = asyncio.Event()
    await world.start(wait=False)
    await eventually(lambda: world.user.online)
    await world.bale.write(SARA, SARA.id, "right after")
    await eventually(lambda: world.store.by_peer(SARA))
    sweep.set()
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    await eventually(lambda: world.telegram.chat("Sara") == ["during the outage", "right after"])


async def test_the_sweep_finds_what_no_push_announced(world):
    world.options = {"sweep_seconds": 0.3}
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.push = False
    await world.bale.write(SARA, SARA.id, "silent")
    await world.bale.write(OMID, OMID.id, "silent too")
    await eventually(lambda: "silent" in world.telegram.chat("Sara"))
    await eventually(lambda: world.telegram.panel("Omid"))


async def test_answer_lost_after_delivery_is_not_sent_again(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_answers = 1
    sent = world.telegram.send(topic, "once")
    await eventually(lambda: world.telegram.reactions.get(sent) == "👍", 15)
    await world.quiet()
    assert world.bale.texts(SARA) == ["hello", "once"] and len(world.bale.sends) == 1
    assert world.telegram.chat("Sara") == ["hello"]


async def test_request_lost_before_delivery_is_sent_again_with_the_same_id(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_requests = 1
    sent = world.telegram.send(topic, "once")
    await eventually(lambda: any("Checking" in n.text for n in world.telegram.notes()))
    chosen = world.store.outgoing_by_telegram(sent).bale_id
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "once"], 15)
    assert [send[2] for send in world.bale.sends] == [chosen]
    await eventually(lambda: not world.telegram.notes())


async def test_a_message_in_doubt_holds_back_the_next_one(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_requests = 1
    for text in ("first", "second"):
        world.telegram.send(topic, text)
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "first", "second"], 15)


@pytest.mark.parametrize("delivered", [True, False])
async def test_crash_during_a_send(world, delivered):
    """The process dies after the request left, before the answer was stored."""
    await world.start()
    topic = await world.sync(SARA, "Sara")
    conversation = world.store.by_topic(topic)
    await world.stop()
    store = Store(world.dir / "bridge.sqlite3")
    outbox_id = store.enqueue(conversation, 9999, 1234567890123456, "crash", None, None, "seen")
    assert store.begin_send(store.outgoing(outbox_id)) == "go"
    store.close()
    if delivered:
        await world.bale.write(SARA, ME, "crash")
        world.bale.chats[SARA][-1].id = 1234567890123456
    await world.start()
    await eventually(lambda: world.store.outgoing(outbox_id).state == "sent")
    await world.quiet()
    assert world.bale.texts(SARA) == ["hello", "crash"]
    assert len(world.bale.sends) == (0 if delivered else 1)
    assert world.telegram.chat("Sara") == ["hello"]


async def test_doubt_that_cannot_be_settled_is_left_to_the_owner(world, monkeypatch):
    async def too_long(*args):
        raise TooLong

    await world.start()
    topic = await world.sync(SARA, "Sara")
    monkeypatch.setattr(world.user, "find_message", too_long)
    world.bale.lose_requests = 1
    world.telegram.send(topic, "unsure")
    await eventually(
        lambda: any("may already have it" in n.text for n in world.telegram.notes()), 15
    )
    await world.quiet()
    assert world.bale.sends == []


async def test_telegram_outage_delays_but_loses_nothing(world):
    await world.start()
    await world.sync(SARA, "Sara", "m0")
    world.telegram.down = True
    for number in range(1, 4):
        await world.bale.write(SARA, SARA.id, f"m{number}")
    await world.quiet()
    world.telegram.down = False
    await eventually(lambda: world.telegram.chat("Sara") == ["m0", "m1", "m2", "m3"], 15)


async def test_flood_limit_is_respected(world):
    await world.start()
    await world.sync(SARA, "Sara", "m0")
    world.telegram.flood = 2
    await world.bale.write(SARA, SARA.id, "m1")
    await eventually(lambda: world.telegram.chat("Sara") == ["m0", "m1"])


async def test_deleted_topic_comes_back_for_a_synced_chat(world):
    await world.start()
    old = await world.sync(SARA, "Sara")
    world.telegram.delete_topic(old)
    await world.bale.write(SARA, SARA.id, "still here")
    await eventually(lambda: world.telegram.chat("Sara") == ["still here"])
    new = world.telegram.topic("Sara")
    world.telegram.send(old, "into the void")
    world.telegram.send(new, "answer")
    await eventually(lambda: world.bale.texts(SARA)[-1] == "answer")
    assert "into the void" not in world.bale.texts(SARA)


async def test_refused_login_is_reported_once(world):
    world.bale.unauthorized = True
    await world.start(wait=False)
    find = lambda: [m for m in world.telegram.shown.values() if "refused the saved login" in m.text]  # noqa: E731
    world.telegram.fail_after = 0  # Telegram loses the first try
    await eventually(find)
    await world.quiet()
    assert len(find()) == 1
