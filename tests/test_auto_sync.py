"""AUTO_SYNC_PEOPLE: people are synced without asking, everyone else is not."""

from __future__ import annotations

import asyncio

from conftest import eventually
from fake_bale import A_BOT, CHANNEL, FAMILY, ME, OFFICIAL, OMID, SARA

SECRET = "the-secret-body"


async def test_a_new_person_arrives_without_a_press(world):
    world.options = {"auto_sync_people": True}
    await world.start()
    await world.bale.write(SARA, SARA.id, "one")
    await world.bale.write(SARA, SARA.id, "two")
    await eventually(lambda: world.telegram.chat("Sara") == ["one", "two"])
    assert world.telegram.panel("Sara").text.startswith("Synced")
    assert "Sync this chat here?" not in world.telegram.everything()
    world.telegram.send(world.telegram.topic("Sara"), "an answer")
    await eventually(lambda: world.bale.texts(SARA)[-1] == "an answer")


async def test_a_group_still_asks(world):
    world.options = {"auto_sync_people": True}
    await world.start()
    await world.bale.write(FAMILY, 2001, SECRET)
    await eventually(lambda: "Sync this chat here?" in world.telegram.panel("Family").text)
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_bots_services_and_excluded_people_are_never_synced(world):
    world.options = {"auto_sync_people": True, "excluded_users": frozenset({OMID.id})}
    await world.start()
    for peer in (A_BOT, OFFICIAL, OMID):
        await world.bale.write(peer, peer.id, SECRET)
    await world.bale.write(CHANNEL, 2001, SECRET)
    await eventually(lambda: world.store.counts().get("excluded") == 4)
    await world.restart()
    await world.quiet()
    assert world.telegram.topics == {} and SECRET not in world.telegram.everything()


async def test_a_no_is_final(world):
    world.options = {"auto_sync_people": True}
    await world.start()
    await world.bale.write(SARA, SARA.id, "one")
    await eventually(lambda: world.telegram.chat("Sara") == ["one"])
    world.telegram.press(world.telegram.panel("Sara"), "Stop syncing")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.restart()
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_an_old_question_is_not_answered_by_the_setting(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, SECRET)
    await eventually(lambda: world.telegram.panel("Sara"))
    await world.stop()
    world.options = {"auto_sync_people": True}
    await world.start()
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    assert SECRET not in world.telegram.everything()


async def test_old_chats_stay_out_and_own_messages_sync_nothing(world):
    world.options = {"auto_sync_people": True}
    await world.bale.write(OMID, OMID.id, "old")
    await world.start()
    await world.bale.write(SARA, ME, "I write first")
    await world.quiet()
    assert world.telegram.topics == {}


async def test_a_stop_before_the_first_copy_loses_nothing(world):
    world.options = {"auto_sync_people": True}
    await world.start()
    world.bale.gates["LoadHistory"] = asyncio.Event()  # history does not answer yet
    await world.bale.write(SARA, SARA.id, "one")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))
    await world.stop()
    world.bale.gates.clear()
    await world.start()
    await eventually(lambda: world.telegram.chat("Sara") == ["one"])


async def test_removing_an_exclusion_does_not_sync_the_person(world):
    """The owner wrote to this person, who was excluded before or after that."""
    await world.start()
    await world.bale.write(SARA, ME, "I write first")
    world.bridge.sweeps.kick(0)
    await eventually(lambda: world.store.by_peer(SARA).state == "quiet")
    await world.stop()
    world.options = {"excluded_users": frozenset({SARA.id, OMID.id})}
    await world.start()
    assert world.store.by_peer(SARA).state == "excluded"
    await world.bale.write(OMID, ME, "I write here too")
    world.bridge.sweeps.kick(0)
    await eventually(lambda: world.store.by_peer(OMID).state == "excluded")
    await world.stop()
    world.options = {"auto_sync_people": True}
    await world.start()
    for peer in (SARA, OMID):
        await world.bale.write(peer, peer.id, SECRET)
    await world.quiet()
    assert world.telegram.topics == {} and SECRET not in world.telegram.everything()


async def test_a_cut_history_is_announced_in_the_new_topic(world):
    world.options = {"auto_sync_people": True, "catch_up": 2}
    await world.start()
    topic = asyncio.Event()  # Telegram creates it only after history was read
    world.telegram.gates = [("createForumTopic", topic)]
    for text in ("one", "two", "three"):
        await world.bale.write(SARA, SARA.id, text, announce=False)
    await world.bale.write(SARA, SARA.id, "four")
    await eventually(lambda: world.store.counts()["to_telegram"] == 2)
    topic.set()
    notice = "Only the newest 2 messages are copied. Older ones stay on Bale."
    await eventually(lambda: world.telegram.chat("Sara") == [notice, "three", "four"])


async def test_a_first_message_that_history_shows_late_arrives_soon(world):
    world.options = {"auto_sync_people": True}
    await world.start()
    first = await world.bale.write(SARA, SARA.id, "one", announce=False)
    world.bale.hidden = {first.id}
    await world.bale.announce(SARA, first)
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))
    await eventually(lambda: world.bale.requests.count("LoadHistory") >= 2)
    assert world.telegram.chat("Sara") == []
    world.bale.hidden = set()
    await eventually(lambda: world.telegram.chat("Sara") == ["one"])
