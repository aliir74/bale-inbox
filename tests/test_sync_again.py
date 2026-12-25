"""Sync after Ignore: nothing from the ignored time is copied, and nothing after it is lost."""

from __future__ import annotations

import asyncio

import pytest
from conftest import eventually
from fake_bale import SARA

from bale_inbox import store
from bale_inbox.bale.models import PeerInfo
from bale_inbox.store import now_ms

SECRET = "the-secret-body"
IN_DOUBT = "Messages from the moment you pressed Sync are only on Bale."


async def stop_syncing(world, label: str) -> None:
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
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))


async def lose_bale(world) -> None:
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)


@pytest.mark.parametrize("label", ["Stop syncing", "Stop and delete topic"])
async def test_an_ignored_message_nobody_announced_stays_on_bale(world, label):
    """Bale's clock is ahead, so the message seems to be newer than the press."""
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world, label)
    await lose_bale(world)
    ignored = await world.bale.write(SARA, SARA.id, SECRET)
    assert ignored.date > now_ms() + 3000
    await sync_again(world)
    world.bale.down = False
    await eventually(lambda: IN_DOUBT in world.telegram.everything())
    await world.bale.write(SARA, SARA.id, "welcome back")
    await eventually(lambda: "welcome back" in world.telegram.chat("Sara"))
    await world.restart()
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_messages_from_an_outage_after_the_press_arrive(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world, "Stop syncing")
    await lose_bale(world)
    await world.bale.write(SARA, SARA.id, SECRET)
    await sync_again(world)
    world.bale.clock += 120_000
    await world.bale.write(SARA, SARA.id, "two minutes later")
    world.bale.down = False
    await eventually(lambda: "two minutes later" in world.telegram.chat("Sara"))
    assert SECRET not in world.telegram.everything()


async def test_a_message_right_after_the_press_is_not_lost(world):
    """History answers slowly, so it shows the message in its first answer after the press."""
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world, "Stop syncing")
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    history = world.bale.gates["LoadHistory"] = asyncio.Event()
    await sync_again(world)
    await world.bale.write(SARA, SARA.id, "right after")
    await world.bale.write(SARA, SARA.id, "and one more")
    await world.quiet(0.2)
    history.set()
    await eventually(
        lambda: world.telegram.chat("Sara") == ["hello", "right after", "and one more"]
    )
    assert SECRET not in world.telegram.everything() and IN_DOUBT not in world.telegram.everything()


async def test_a_mac_clock_that_runs_ahead_loses_nothing(world, monkeypatch):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world, "Stop syncing")
    monkeypatch.setattr(store, "now_ms", lambda: now_ms() + 300_000)
    await sync_again(world)
    await eventually(lambda: world.store.reopened(world.store.by_peer(SARA).id) is None)
    await world.bale.write(SARA, SARA.id, "new")
    await eventually(lambda: "new" in world.telegram.chat("Sara"))


async def test_announced_messages_stay_hidden_with_a_very_wrong_clock(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world, "Stop syncing")
    world.bale.clock += 300_000
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet(0.2)
    await sync_again(world)
    await world.bale.write(SARA, SARA.id, "new")
    await eventually(lambda: "new" in world.telegram.chat("Sara"))
    assert SECRET not in world.telegram.everything()


def test_a_no_drops_a_notice_that_was_not_shown(tmp_path):
    db = store.Store(tmp_path / "bridge.sqlite3")
    found = db.discover(SARA, 1, incoming=True)
    db.classify(found.id, PeerInfo("Sara", 1, None), enable=True)
    db.tell(found.id, "a notice")
    assert db.conversations_to_deliver() == [found.id]
    db.ignore(found.id)
    assert db.conversations_to_deliver() == []


async def test_the_start_is_found_after_a_restart(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await stop_syncing(world, "Stop syncing")
    await lose_bale(world)
    await world.bale.write(SARA, SARA.id, SECRET)
    await sync_again(world)
    await world.stop()
    world.bale.down = False
    await world.start()
    await eventually(lambda: IN_DOUBT in world.telegram.everything())
    await world.quiet()
    assert SECRET not in world.telegram.everything()
