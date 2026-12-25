"""Sync after Ignore: nothing from the ignored time is copied, and nothing after it is lost.

The fake Bale has its own clock. `world.later` lets time pass there after a press.
"""

from __future__ import annotations

import asyncio

import pytest
from conftest import eventually
from fake_bale import SARA

from bale_inbox.bale.models import PeerInfo
from bale_inbox.store import Store

SECRET = "the-secret-body"
IN_DOUBT = "Messages from the moment you pressed Sync are only on Bale."


async def stop_syncing(world, label: str = "Stop syncing") -> None:
    """The owner gives the chat up, with or without its topic."""
    world.telegram.press(world.telegram.panel("Sara"), label)
    if label == "Stop syncing":
        await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
        return
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Delete this topic"))
    world.telegram.press(world.telegram.panel("Sara"), "Delete topic")
    await eventually(lambda: world.telegram.topics == {})


async def sync_again(world) -> None:
    world.telegram.send(None, "/chats")
    find = lambda: next(  # noqa: E731
        m for m in world.telegram.shown.values() if str(m.id) == world.store.get("list_id")
    )
    world.telegram.press(await eventually(find), "Sync: Sara")
    await eventually(lambda: world.store.by_peer(SARA).state == "enabled")


async def lose_bale(world) -> None:
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)


def told(world) -> int:
    return sum(m.text == IN_DOUBT for m in world.telegram.shown.values())


@pytest.mark.parametrize("label", ["Stop syncing", "Stop and delete topic"])
async def test_an_ignored_message_nobody_announced_stays_on_bale(world, label):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world, label)
    await lose_bale(world)
    await world.bale.write(SARA, SARA.id, SECRET)
    await sync_again(world)
    world.later(3)
    world.bale.down = False
    await eventually(lambda: told(world) == 1)
    await world.bale.write(SARA, SARA.id, "welcome back")
    await eventually(lambda: "welcome back" in world.telegram.chat("Sara"))
    await world.restart()
    await world.quiet()
    assert SECRET not in world.telegram.everything() and told(world) == 1


async def test_an_ignored_message_announced_after_the_press_stays_on_bale(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    ignored = await world.bale.write(SARA, SARA.id, SECRET, announce=False)
    history = world.bale.gates["LoadHistory"] = asyncio.Event()
    await sync_again(world)
    await world.bale.announce(SARA, ignored)
    await world.quiet(0.2)
    history.set()
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_an_ignored_message_that_history_shows_late_stays_on_bale(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    ignored = await world.bale.write(SARA, SARA.id, SECRET, announce=False)
    world.bale.hidden = {ignored.id}
    await sync_again(world)
    await world.quiet()
    world.bale.hidden = set()
    world.later(3)
    await world.bale.write(SARA, SARA.id, "about that", quote=ignored)
    await eventually(lambda: "about that" in world.telegram.chat("Sara")[-1])
    assert "[A message that is only on Bale]" in world.telegram.chat("Sara")[-1]
    assert SECRET not in world.telegram.everything()


@pytest.mark.parametrize("skew", [65_000, 3_600_000, -300_000])
async def test_a_wrong_clock_reveals_and_loses_nothing(world, skew):
    world.bale.skew = skew
    await world.start()
    world.store.set("baseline", 0)  # the chat is new, whatever the clocks say
    await world.sync(SARA, "Sara")
    low, high = world.store.bale_clock()
    assert low < skew < high < low + 5000
    await stop_syncing(world)
    await world.bale.write(SARA, SARA.id, SECRET, announce=False)
    await sync_again(world)
    world.later(3)
    await world.bale.write(SARA, SARA.id, "new")
    await eventually(lambda: "new" in world.telegram.chat("Sara"))
    assert SECRET not in world.telegram.everything()


async def test_without_bales_clock_the_doubt_is_a_minute(world):
    world.bale.dateless = True
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    await world.bale.write(SARA, SARA.id, SECRET, announce=False)
    await sync_again(world)
    await eventually(lambda: told(world) == 1)
    world.later(70)
    await world.bale.write(SARA, SARA.id, "new")
    await eventually(lambda: "new" in world.telegram.chat("Sara"))
    assert SECRET not in world.telegram.everything()


async def test_an_announced_message_stays_on_bale_whatever_the_clocks_say(world):
    world.bale.dateless, world.bale.skew = True, 3_600_000
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet(0.2)
    await sync_again(world)
    await world.bale.write(SARA, SARA.id, "new")
    await eventually(lambda: "new" in world.telegram.chat("Sara"))
    assert SECRET not in world.telegram.everything()


async def test_a_message_in_doubt_does_not_count_for_the_limit(world):
    world.options = {"catch_up": 2}
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    await lose_bale(world)
    for _ in range(3):
        await world.bale.write(SARA, SARA.id, SECRET)
    await sync_again(world)
    world.later(3)
    await world.bale.write(SARA, SARA.id, "one")
    await world.bale.write(SARA, SARA.id, "two")
    world.bale.down = False
    await eventually(lambda: world.telegram.chat("Sara") == ["hello", IN_DOUBT, "one", "two"])


async def test_messages_from_an_outage_after_the_press_arrive(world):
    """More of them than one page of history, and the one in doubt is still mentioned."""
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    await lose_bale(world)
    await world.bale.write(SARA, SARA.id, SECRET)
    await sync_again(world)
    world.later(3)
    for number in range(25):
        await world.bale.write(SARA, SARA.id, f"n{number}")
    world.bale.down = False
    wanted = ["hello", IN_DOUBT, *(f"n{number}" for number in range(25))]
    await eventually(lambda: world.telegram.chat("Sara") == wanted)


async def test_a_new_message_is_not_lost_while_history_is_slow(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    history = world.bale.gates["LoadHistory"] = asyncio.Event()
    await sync_again(world)
    world.later(3)
    await world.bale.write(SARA, SARA.id, "not announced", announce=False)
    await world.quiet(0.2)
    history.set()
    await eventually(lambda: world.telegram.chat("Sara") == ["hello", "not announced"])


async def test_the_start_survives_a_restart(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world)
    await lose_bale(world)
    await world.bale.write(SARA, SARA.id, SECRET)
    await sync_again(world)
    await world.stop()
    world.bale.down = False
    await world.start()
    await eventually(lambda: told(world) == 1)
    await world.quiet()
    assert SECRET not in world.telegram.everything()


def test_a_no_drops_a_notice_that_was_not_shown(tmp_path):
    db = Store(tmp_path / "bridge.sqlite3")
    found = db.discover(SARA, 1, incoming=True)
    db.classify(found.id, PeerInfo("Sara", 1, None), enable=True)
    db.tell(found.id, "a notice")
    assert db.conversations_to_deliver() == [found.id]
    db.ignore(found.id)
    assert db.conversations_to_deliver() == []
