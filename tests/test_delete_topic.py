"""Giving up a chat together with its topic."""

from __future__ import annotations

from types import SimpleNamespace

from conftest import eventually
from fake_bale import FAMILY, OMID, SARA
from fake_telegram import OWNER

from bale_inbox import render
from bale_inbox.bale.models import USER, Peer, PeerInfo
from bale_inbox.bridge import Bridge
from bale_inbox.store import Store

SECRET = "the-secret-body"


def chats_list(world):
    return next(m for m in world.telegram.shown.values() if "✅ synced" in m.text)


async def ask(world, name: str) -> None:
    world.telegram.press(world.telegram.panel(name), "delete topic")
    await eventually(lambda: world.telegram.panel(name).text.startswith("Delete this topic"))


async def test_a_group_and_its_topic_go_away_for_good(world):
    await world.start()
    kept = await world.sync(SARA, "Sara")
    topic = await world.sync(FAMILY, "Family")
    await ask(world, "Family")
    world.telegram.press(world.telegram.panel("Family"), "Delete topic")
    await eventually(lambda: list(world.telegram.topics) == [kept])
    assert all(m.topic != topic for m in world.telegram.shown.values())
    await world.bale.write(FAMILY, 2001, SECRET)
    await world.restart()
    await world.bale.write(FAMILY, 2001, SECRET)
    await world.bale.write(SARA, SARA.id, "still here")
    await eventually(lambda: "still here" in world.telegram.chat("Sara"))
    await world.quiet()
    assert list(world.telegram.topics) == [kept]
    assert SECRET not in world.telegram.everything()
    assert world.telegram.calls.count("deleteForumTopic") == 1


async def test_nothing_is_deleted_without_a_second_press(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await ask(world, "Sara")
    await world.bale.write(SARA, SARA.id, "still synced")
    await eventually(lambda: "still synced" in world.telegram.chat("Sara"))
    old = world.telegram.panel("Sara").buttons[0][0]["callback_data"]
    world.telegram.press(world.telegram.panel("Sara"), "Keep")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))
    world.telegram.press_data(world.telegram.panel("Sara").id, topic, old)
    await eventually(lambda: "This button is out of date." in world.telegram.answers)
    await world.quiet()
    assert world.telegram.topic("Sara") == topic
    assert world.store.by_topic(topic).state == "enabled"


async def test_another_decision_withdraws_the_question(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await ask(world, "Sara")
    panel = world.telegram.panel("Sara")
    old = panel.buttons[0][0]["callback_data"]
    world.telegram.send(topic, "/ignore")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    world.telegram.press_data(panel.id, topic, old)
    await eventually(lambda: "This button is out of date." in world.telegram.answers)
    assert world.telegram.topic("Sara") == topic


async def test_delete_by_command_asks_at_the_end_of_the_topic(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    first = world.telegram.panel("Sara")
    command = world.telegram.send(topic, "/delete")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Delete this topic"))
    assert world.telegram.panel("Sara").id > command
    await eventually(lambda: world.telegram.shown[first.id].text.startswith("The buttons moved"))
    assert world.telegram.shown[first.id].buttons == []
    world.telegram.press(world.telegram.panel("Sara"), "Delete topic")
    await eventually(lambda: world.telegram.topics == {})
    assert world.bale.sends == []


async def test_a_deleted_chat_comes_back_from_the_list(world):
    await world.start()
    old = await world.sync(SARA, "Sara")
    await ask(world, "Sara")
    world.telegram.press(world.telegram.panel("Sara"), "Delete topic")
    await eventually(lambda: world.telegram.topics == {})
    await world.bale.write(SARA, SARA.id, SECRET)
    await world.quiet()
    world.telegram.send(None, "/chats")
    await eventually(lambda: chats_list(world))
    await eventually(lambda: world.store.get("list_id") == str(chats_list(world).id))
    world.telegram.press(chats_list(world), "Sync: Sara")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Synced"))
    await world.quiet()
    await world.bale.write(SARA, SARA.id, "welcome back")
    await eventually(lambda: world.telegram.chat("Sara") == ["welcome back"])
    assert world.telegram.topic("Sara") != old
    world.telegram.send(world.telegram.topic("Sara"), "thanks")
    await eventually(lambda: world.bale.texts(SARA)[-1] == "thanks")
    assert SECRET not in world.telegram.everything()


async def test_an_unanswered_question_can_be_deleted_too(world):
    await world.start()
    await world.bale.write(FAMILY, 2001, SECRET)
    await eventually(lambda: world.telegram.panel("Family"))
    await ask(world, "Family")
    world.telegram.press(world.telegram.panel("Family"), "Delete topic")
    await eventually(lambda: world.telegram.topics == {})
    await world.bale.write(FAMILY, 2001, SECRET)
    await world.quiet()
    assert world.telegram.topics == {} and SECRET not in world.telegram.everything()


async def test_a_deletion_is_finished_after_a_crash(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await ask(world, "Sara")
    panel = world.telegram.panel("Sara")
    await world.stop()
    world.telegram.press(panel, "Delete topic")
    await world.start()
    await eventually(lambda: world.telegram.topics == {})
    world.store.set(f"delete_topic:{topic}", 1)  # the process died before it noted the success
    await world.restart()
    await eventually(lambda: world.store.topics_to_delete() == [])
    assert world.telegram.calls.count("deleteForumTopic") == 2


async def test_a_deletion_waits_for_telegram(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.down = True
    world.store.delete_topic(world.store.by_topic(topic).id)
    world.bridge.removals.kick(topic)
    await world.quiet()
    assert world.store.topics_to_delete() == [topic] and world.telegram.topics
    await world.stop()
    world.telegram.down = False
    await world.start()
    await eventually(lambda: world.telegram.topics == {})
    await eventually(lambda: world.store.topics_to_delete() == [])


async def test_a_refused_deletion_is_reported_and_the_chat_stays_off(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.refuse_delete = True
    await ask(world, "Sara")
    world.telegram.press(world.telegram.panel("Sara"), "Delete topic")
    await eventually(lambda: "Delete it yourself" in world.telegram.everything())
    world.telegram.send(topic, "not for Sara any more")
    await eventually(lambda: any("not linked" in n.text for n in world.telegram.notes()))
    await world.quiet()
    assert world.bale.sends == [] and world.store.topics_to_delete() == []


async def test_waiting_messages_are_cancelled_with_the_topic(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    world.telegram.send(topic, SECRET)
    await eventually(lambda: world.store.counts()["to_bale"] == 1)
    await ask(world, "Sara")
    world.telegram.press(world.telegram.panel("Sara"), "Delete topic")
    await eventually(lambda: world.telegram.topics == {})
    world.bale.down = False
    await eventually(lambda: world.user.online)
    await world.quiet()
    assert world.bale.sends == [] and world.store.statuses_to_show() == []


async def test_a_topic_stays_while_a_send_is_in_doubt(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    conversation = world.store.by_topic(topic)
    item = world.store.outgoing(
        world.store.enqueue(conversation, 9001, 9002, "maybe sent", None, None, "seen")
    )
    assert world.store.begin_send(item) == "go"
    await ask(world, "Sara")
    world.telegram.press(world.telegram.panel("Sara"), "Delete topic")
    await eventually(lambda: any("on its way to Bale" in a for a in world.telegram.answers))
    await world.quiet()
    assert world.telegram.topic("Sara") == topic
    assert world.store.by_topic(topic).state == "enabled"


async def test_only_the_owner_can_delete(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await ask(world, "Sara")
    world.telegram.press(world.telegram.panel("Sara"), "Delete topic", sender=OMID.id)
    await world.quiet()
    assert world.telegram.topic("Sara") == topic


def test_a_long_list_keeps_every_chat_without_a_topic(tmp_path):
    store = Store(tmp_path / "bridge.sqlite3")
    bridge = Bridge(store, None, SimpleNamespace(owner=OWNER), tmp_path)
    for number in range(60):
        found = store.discover(Peer(USER, 5000 + number), 1, incoming=True)
        store.classify(found.id, PeerInfo(f"Person {number:02}", 1, None))
        store.set_topic(found.id, 100 + number)
    hidden = store.by_topic(159)
    store.delete_topic(hidden.id)
    text, buttons = bridge._chats()
    assert len(buttons) == 40 and "Sync: Person 59" in str(buttons)
    assert text.endswith("and 20 more")


def test_panels_are_redrawn_once_after_an_update(tmp_path):
    store = Store(tmp_path / "bridge.sqlite3")
    found = store.discover(SARA, 1, incoming=True)
    store.redraw_panels(render.PANEL_VERSION)
    first = store.conversation(found.id).panel_rev
    store.redraw_panels(render.PANEL_VERSION)
    assert store.conversation(found.id).panel_rev == first
    store.redraw_panels(render.PANEL_VERSION + 1)
    assert store.conversation(found.id).panel_rev == first + 1
