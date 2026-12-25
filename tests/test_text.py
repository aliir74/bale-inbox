"""Text end to end: the real adapters between a fake Bale server and a fake Bot API."""

from __future__ import annotations

from datetime import datetime

from conftest import eventually
from fake_bale import FAMILY, ME, OMID, SARA, document

from bale_inbox import bridge


async def test_message_prompt_sync_and_answer(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "سلام 😂\nخوبی؟")
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    await eventually(lambda: world.telegram.chat("Sara") == ["سلام 😂\nخوبی؟"])

    topic = world.telegram.topic("Sara")
    sent = world.telegram.send(topic, "  خوبم ❤️\n  تو چطوری؟  ")
    await eventually(lambda: world.bale.texts(SARA)[-1] == "  خوبم ❤️\n  تو چطوری؟  ")
    await eventually(lambda: world.telegram.reactions.get(sent) == "👍")
    await world.quiet()
    assert world.telegram.chat("Sara") == ["سلام 😂\nخوبی؟"], "the answer must not echo back"
    assert world.telegram.notes() == []


async def test_live_messages_keep_their_order(world):
    await world.start()
    await world.sync(SARA, "Sara", "0")
    for number in range(1, 30):
        await world.bale.write(SARA, SARA.id, str(number))
    await eventually(lambda: world.telegram.chat("Sara") == [str(n) for n in range(30)])


async def test_two_chats_never_mix(world):
    await world.start()
    sara, omid = await world.sync(SARA, "Sara"), await world.sync(OMID, "Omid")
    for number in range(8):
        world.telegram.send(sara, f"to Sara {number}")
        world.telegram.send(omid, f"to Omid {number}")
    await eventually(lambda: len(world.bale.sends) == 16)
    assert world.bale.texts(SARA)[1:] == [f"to Sara {n}" for n in range(8)]
    assert world.bale.texts(OMID)[1:] == [f"to Omid {n}" for n in range(8)]


async def test_group_messages_name_the_sender(world):
    await world.start()
    await world.sync(FAMILY, "Family", "dinner?")
    await world.bale.write(FAMILY, OMID.id, "yes")
    await eventually(lambda: world.telegram.chat("Family") == ["Sara\ndinner?", "Omid\nyes"])
    world.telegram.send(world.telegram.topic("Family"), "me too")
    await eventually(lambda: world.bale.texts(FAMILY)[-1] == "me too")
    assert world.bale.sends[-1][:2] == (FAMILY, 2)


async def test_own_messages_from_another_device_appear_once(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await world.bale.write(SARA, ME, "typed in Bale")
    await eventually(lambda: "You, from Bale\ntyped in Bale" in world.telegram.chat("Sara"))
    # Bale can also announce an own message without its content.
    stored = await world.bale.write(SARA, ME, "second", announce=False)
    await world.bale.announce_own(SARA, stored)
    await eventually(lambda: "You, from Bale\nsecond" in world.telegram.chat("Sara"))
    await world.bale.announce(SARA, stored)
    await world.quiet()
    assert len(world.telegram.chat("Sara")) == 3


async def test_replies_quote_the_right_message_in_both_directions(world):
    await world.start()
    topic = await world.sync(SARA, "Sara", "question one")
    second = await world.bale.write(SARA, SARA.id, "question two")
    await eventually(lambda: len(world.telegram.chat("Sara")) == 2)
    shown = {m.text: m.id for m in world.telegram.shown.values()}

    world.telegram.send(topic, "answer two", reply_to=shown["question two"])
    await eventually(lambda: world.bale.texts(SARA)[-1] == "answer two")
    assert world.bale.chats[SARA][-1].quote[1] == {1: second.id}
    assert world.bale.chats[SARA][-1].quote[4] == second.date

    # Bale to Telegram: a reply to the owner's own Telegram message.
    mine = world.telegram.send(topic, "dinner at 8")
    await eventually(lambda: world.telegram.reactions.get(mine) == "👍")
    await world.bale.write(SARA, SARA.id, "ok!", quote=world.bale.chats[SARA][-1])
    await eventually(lambda: world.telegram.chat("Sara")[-1] == "ok!")
    assert max(world.telegram.shown.values(), key=lambda m: m.id).reply_to == mine


async def test_reply_to_a_message_from_before_the_bridge_shows_the_quote(world):
    old = await world.bale.write(SARA, SARA.id, "an old plan")
    await world.start()
    await world.sync(SARA, "Sara")
    await world.bale.write(SARA, SARA.id, "about this", quote=old)
    await eventually(lambda: world.telegram.chat("Sara")[-1] == "an old plan\nabout this")


async def test_reply_to_a_message_still_in_the_queue(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    first = world.telegram.send(topic, "first")
    world.telegram.send(topic, "about first", reply_to=first)
    await eventually(lambda: len(world.telegram.notes()) == 2)
    world.bale.down = False
    await eventually(lambda: world.bale.texts(SARA)[-2:] == ["first", "about first"])
    sent_first, sent_second = world.bale.chats[SARA][-2:]
    assert sent_second.quote[1] == {1: sent_first.id}


async def test_long_text_is_split_without_loss(world):
    await world.start()
    await world.sync(SARA, "Sara")
    text = "سلام 😂 " * 1500
    await world.bale.write(SARA, SARA.id, text)
    await eventually(lambda: "".join(world.telegram.chat("Sara")[1:]) == text)
    assert len(world.telegram.chat("Sara")) > 3


async def test_late_copies_show_their_time_and_only_the_newest_rings(world, monkeypatch):
    monkeypatch.setattr(bridge, "LATE", -60_000)  # every message counts as late
    await world.start()
    await world.bale.write(FAMILY, OMID.id, "first")
    await world.bale.write(FAMILY, ME, "mine")
    await world.bale.write(FAMILY, OMID.id, "last")
    await eventually(lambda: world.telegram.panel("Family"))
    world.telegram.press(world.telegram.panel("Family"), "Sync")
    lines = await eventually(lambda: len(found := world.telegram.chat("Family")) == 3 and found)
    times = [
        f"{datetime.fromtimestamp(m.date / 1000):%b %-d, %H:%M}" for m in world.bale.chats[FAMILY]
    ]
    assert lines == [
        f"Omid · {times[0]}\nfirst", f"You, from Bale · {times[1]}\nmine", f"Omid · {times[2]}\nlast",
    ]  # fmt: skip
    copies = [m for m in world.telegram.shown.values() if m.text in lines]
    assert [m.silent for m in copies] == [True, True, False]


async def test_a_first_catch_up_makes_one_sound(world):
    await world.start()
    for text in ("one", "two", "three"):
        await world.bale.write(SARA, SARA.id, text)
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    await eventually(lambda: world.telegram.chat("Sara") == ["one", "two", "three"])
    copies = [m for m in world.telegram.shown.values() if m.text in ("one", "two", "three")]
    assert [m.silent for m in copies] == [True, True, False]


async def test_a_long_message_makes_one_sound(world):
    await world.start()
    long = "word " * 1200
    world.bale.files[7] = b"a file"
    await world.bale.write(SARA, SARA.id, "first")
    await world.bale.write(SARA, SARA.id, long)
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    await eventually(lambda: len(world.telegram.chat("Sara")) == 3)
    await world.bale.write(SARA, SARA.id, document(7, "a.txt", "text/plain", 6, None, long[:2000]))
    await eventually(lambda: len(world.telegram.chat("Sara")) == 5)
    copies = [
        m for m in world.telegram.shown.values()
        if m.kind != "text" or m.text.startswith(("first", "word"))
    ]  # fmt: skip
    assert [m.silent for m in copies] == [True, False, True, False, True]


async def test_the_limit_is_mentioned_only_if_it_left_something_out(world):
    world.options = {"catch_up": 2}
    await world.start()
    await world.sync(SARA, "Sara", "one")
    for text in ("two", "three", "four", "five"):
        await world.bale.write(SARA, SARA.id, text)
        await eventually(lambda text=text: world.telegram.chat("Sara")[-1] == text)
    assert world.telegram.chat("Sara") == ["one", "two", "three", "four", "five"]
    await world.bale.write(OMID, OMID.id, "a")
    await world.bale.write(OMID, OMID.id, "b")
    await world.bale.write(OMID, OMID.id, "c")
    await eventually(lambda: world.telegram.panel("Omid"))
    world.telegram.press(world.telegram.panel("Omid"), "Sync")
    notice = "Only the newest 2 messages are copied. Older ones stay on Bale."
    await eventually(lambda: world.telegram.chat("Omid") == [notice, "b", "c"])


async def test_a_gap_behind_the_owners_answer_is_mentioned(world):
    """The answer is known already, but what came before it was never read."""
    world.options = {"catch_up": 2}
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.push = False
    await world.bale.write(SARA, SARA.id, "missed")
    answer = world.telegram.send(topic, "an answer")
    await eventually(lambda: world.telegram.reactions.get(answer) == "👍")
    await world.bale.write(SARA, SARA.id, "one")
    world.bale.push = True
    await world.bale.write(SARA, SARA.id, "two")
    notice = "Only the newest 2 messages are copied. Older ones stay on Bale."
    await eventually(lambda: world.telegram.chat("Sara") == ["hello", notice, "one", "two"])


async def test_messages_on_time_carry_no_time(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await world.bale.write(SARA, SARA.id, "now")
    await eventually(lambda: world.telegram.chat("Sara") == ["hello", "now"])
