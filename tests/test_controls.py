"""Read marks and status."""

from __future__ import annotations

from conftest import eventually
from fake_bale import OMID, SARA


async def test_reading_in_telegram_marks_nothing_read(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.send(topic, "an answer")
    await eventually(lambda: world.bale.sends)
    await world.quiet()
    assert world.bale.reads == []


async def test_mark_read_covers_only_what_was_shown(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    shown = await world.bale.write(SARA, SARA.id, "seen")
    await eventually(lambda: "seen" in world.telegram.chat("Sara"))
    world._api._pacer.block(1.5)  # Telegram's rate limit holds the next message back
    await world.bale.write(SARA, SARA.id, "not shown yet")
    await eventually(lambda: world.store.counts()["to_telegram"] == 1)
    world.telegram.send(topic, "/read")
    await eventually(lambda: world.bale.reads == [(SARA, shown.date)])
    assert "not shown yet" not in world.telegram.chat("Sara")


async def test_read_by_button_and_by_command(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.press(world.telegram.panel("Sara"), "Mark read")
    await eventually(lambda: "Marked read on Bale" in world.telegram.panel("Sara").text)
    second = await world.bale.write(SARA, SARA.id, "second")
    await eventually(lambda: "second" in world.telegram.chat("Sara"))
    world.telegram.send(topic, "/read")
    await eventually(lambda: world.bale.reads[-1] == (SARA, second.date))
    assert {peer for peer, _ in world.bale.reads} == {SARA} and world.bale.sends == []


async def test_read_mark_waits_for_bale(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    world.telegram.send(topic, "/read")
    await eventually(lambda: world.store.by_topic(topic).read_wanted)
    await world.stop()
    world.bale.down = False
    await world.start()
    await eventually(lambda: [peer for peer, _ in world.bale.reads] == [SARA])


async def test_nothing_is_read_in_a_chat_without_a_choice(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "hello")
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.send(world.telegram.topic("Sara"), "/read")
    await eventually(lambda: "There is nothing to mark as read." in world.telegram.everything())
    await world.quiet()
    assert world.bale.reads == []


async def test_status_report(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.write(OMID, OMID.id, "hello")
    await eventually(lambda: world.telegram.panel("Omid"))
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    world.telegram.send(topic, "waiting text")
    await eventually(lambda: world.store.counts()["to_bale"] == 1)
    world.telegram.send(None, "/status")
    report = await eventually(
        lambda: next(m.text for m in world.telegram.shown.values() if m.text.startswith("Bale:"))
    )
    assert "not reachable" in report
    for line in ("Synced chats: 1", "Waiting for your choice: 1", "on the way to Bale: 1"):
        assert line in report
