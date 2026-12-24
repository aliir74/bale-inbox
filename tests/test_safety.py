"""A message leaves for Bale only from the owner, in a mapped and enabled topic, unchanged."""

from __future__ import annotations

import pytest
from conftest import eventually
from fake_bale import OMID, SARA
from fake_telegram import OWNER

from bale_inbox.bale.models import PeerInfo
from bale_inbox.store import IdentityMismatch, Store

STRANGER = 666


async def refused(world, reason: str) -> None:
    await eventually(lambda: any(reason in note.text for note in world.telegram.notes()))
    await world.quiet(0.2)
    assert world.bale.sends == []


async def test_other_people_and_chats_are_ignored(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    shown = len(world.telegram.shown)
    message = world.telegram.message
    world.telegram.feed(message=message(topic, sender=STRANGER, text="x"))
    world.telegram.feed(message=message(topic, sender=STRANGER, chat=STRANGER, text="x"))
    world.telegram.feed(message=message(topic, chat=-100123, text="x"))
    world.telegram.feed(message=message(topic, text="x", business_connection_id="b"))
    group = message(topic, text="x")
    group["chat"]["type"] = "supergroup"
    world.telegram.feed(message=group)
    robot = message(topic, text="x")
    robot["from"]["is_bot"] = True
    world.telegram.feed(message=robot)
    world.telegram.press(world.telegram.panel("Sara"), "Stop", sender=STRANGER)
    await world.quiet()
    assert world.bale.sends == []
    assert len(world.telegram.shown) == shown, "strangers get no answer"
    assert world.store.by_topic(topic).state == "enabled"


async def test_unmapped_topic(world):
    await world.start()
    await world.sync(SARA, "Sara")
    world.telegram.topics[4242] = "Made by hand"
    world.telegram.send(4242, "x")
    await refused(world, "not linked")


async def test_outside_any_topic(world):
    await world.start()
    await world.sync(SARA, "Sara")
    world.telegram.send(None, "x")
    await refused(world, "Write in a chat's topic")


async def test_before_the_choice(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "hello")
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.send(world.telegram.topic("Sara"), "x")
    await refused(world, "Press Sync")


async def test_after_opting_out(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.press(world.telegram.panel("Sara"), "Stop")
    world.telegram.send(topic, "x")
    await refused(world, "Press Sync")


async def test_commands_are_not_sent(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    for text in ("/secret", "/start", "/status", "/help me"):
        world.telegram.send(topic, text)
    await refused(world, "commands")


async def test_edits_never_send(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    sent = world.telegram.send(topic, "original")
    await eventually(lambda: world.telegram.reactions.get(sent) == "👍")
    edited = world.telegram.message(topic, text="changed") | {"message_id": sent}
    world.telegram.feed(edited_message=edited)
    await eventually(
        lambda: any("Edits are not synced" in m.text for m in world.telegram.shown.values())
    )
    assert world.bale.texts(SARA) == ["hello", "original"]


async def test_editing_a_waiting_message_corrects_it(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    waiting = world.telegram.send(topic, "at 5")
    await eventually(world.telegram.notes)
    world.telegram.feed(
        edited_message=world.telegram.message(topic, text="at 6") | {"message_id": waiting}
    )
    await eventually(lambda: world.store.outgoing_by_telegram(waiting).text == "at 6")
    world.bale.down = False
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "at 6"])


async def test_cancelling_a_waiting_message(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    world.telegram.send(topic, "no")
    world.telegram.send(topic, "yes")
    note = (await eventually(lambda: len(n := world.telegram.notes()) == 2 and n))[0]
    world.telegram.press(note, "Cancel")
    await eventually(lambda: any("You cancelled it" in n.text for n in world.telegram.notes()))
    world.bale.down = False
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "yes"])


async def test_opting_out_cancels_waiting_messages(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    world.telegram.send(topic, "never")
    await eventually(world.telegram.notes)
    world.telegram.press(world.telegram.panel("Sara"), "Stop")
    await eventually(lambda: any("turned off" in n.text for n in world.telegram.notes()))
    world.bale.down = False
    await refused(world, "turned off")


async def test_old_buttons_do_nothing(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "hello")
    await eventually(lambda: world.telegram.panel("Sara"))
    old = world.telegram.panel("Sara")
    data = [b["callback_data"] for b in old.buttons[0]]
    world.telegram.press(old, "Ignore")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    world.telegram.press_data(old.id, old.topic, data[0])  # the first Sync button
    await eventually(lambda: "This button is out of date." in world.telegram.answers)
    assert world.store.by_topic(old.topic).state == "ignored"


async def test_buttons_work_only_on_their_own_message(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "hello")
    await world.bale.write(OMID, OMID.id, "hello")
    await eventually(lambda: world.telegram.panel("Sara") and world.telegram.panel("Omid"))
    sara, omid = world.telegram.panel("Sara"), world.telegram.panel("Omid")
    sync_sara = sara.buttons[0][0]["callback_data"]
    world.telegram.press_data(omid.id, omid.topic, sync_sara)  # Sara's button, Omid's message
    world.telegram.press_data(sara.id, omid.topic, sync_sara)  # right message, wrong topic
    world.telegram.press_data(sara.id, sara.topic, "c:1:zzzz:sync")
    world.telegram.press_data(sara.id, sara.topic, "c:999:zzzz:sync")
    world.telegram.press_data(sara.id, sara.topic, "garbage")
    await eventually(lambda: world.telegram.answers.count("This button is out of date.") == 5)
    assert {c.state for c in world.store.conversations("pending", "enabled")} == {"pending"}


async def test_message_buttons_work_only_on_their_own_note(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.refuse = (7, "PermissionDenied")
    world.telegram.send(topic, "again")
    note = (await eventually(world.telegram.notes))[0]
    await eventually(lambda: world.store.outgoing_by_telegram(note.reply_to).note_id == note.id)
    world.bale.refuse = None
    retry = note.buttons[0][0]["callback_data"]
    world.telegram.press_data(world.telegram.panel("Sara").id, topic, retry)
    await eventually(lambda: "This button is out of date." in world.telegram.answers)
    await world.quiet()
    assert world.bale.sends == []


async def test_a_message_telegram_puts_elsewhere_is_taken_back(world):
    """Telegram could file a message under General when its topic is gone."""
    await world.start()
    world.telegram.delete_topic(await world.sync(SARA, "Sara"))
    world.telegram.misfile = 1
    await world.bale.write(SARA, SARA.id, "for Sara's topic only")
    await eventually(lambda: "for Sara's topic only" in world.telegram.chat("Sara"))
    assert world.telegram.misfile == 0
    assert all(m.topic in world.telegram.topics for m in world.telegram.shown.values())


async def test_an_expired_button_is_replaced(world):
    await world.start()
    await world.bale.write(SARA, SARA.id, "hello")
    await eventually(lambda: world.telegram.panel("Sara"))
    old = world.telegram.panel("Sara")
    world.telegram.press(old, "Sync", date=0)
    await eventually(lambda: any("expired" in a for a in world.telegram.answers))
    del world.telegram.shown[old.id]
    await eventually(lambda: world.telegram.panel("Sara").id != old.id)
    assert world.store.by_topic(old.topic).state == "pending"


async def test_replies_that_cannot_be_quoted_are_not_sent(world):
    await world.start()
    sara, omid = await world.sync(SARA, "Sara", "from Sara"), await world.sync(OMID, "Omid")
    from_sara = next(m.id for m in world.telegram.shown.values() if m.text == "from Sara")
    world.telegram.send(omid, "x", reply_to=from_sara)
    world.telegram.send(sara, "x", reply_to=world.telegram.panel("Sara").id)
    await eventually(lambda: len(world.telegram.notes()) == 2)
    world.telegram.send(sara, "x", external_reply={"origin": {}})
    await eventually(lambda: len(world.telegram.notes()) == 3)
    await refused(world, "not on Bale")


async def test_first_message_in_a_topic_is_not_taken_for_a_reply(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.send(
        topic, "plain", reply_to_message={"message_id": 1, "forum_topic_created": {"name": "Sara"}}
    )
    await eventually(lambda: world.bale.texts(SARA)[-1] == "plain")


async def test_content_that_cannot_be_exact_is_refused(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    link = [{"type": "text_link", "offset": 0, "length": 4, "url": "https://example.org"}]
    world.telegram.send(topic, "here", entities=link)
    world.telegram.feed(message=world.telegram.message(topic, sticker={"file_id": "s"}))
    await eventually(lambda: len(world.telegram.notes()) == 2)
    await refused(world, "hidden behind text")


async def test_a_repeated_update_sends_once(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    message = world.telegram.message(topic, text="once")
    world.telegram.feed(message=message)
    world.telegram.feed(message=message)
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "once"])
    await world.quiet()
    assert len(world.bale.sends) == 1


async def test_an_update_that_breaks_the_bridge_is_reported_and_skipped(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.feed(message=world.telegram.message(topic, photo=[{"file_id": "p"}]))
    world.telegram.send(topic, "next")
    await eventually(lambda: world.bale.texts(SARA)[-1] == "next")
    await eventually(lambda: any("could not read" in n.text for n in world.telegram.notes()))


async def test_refusal_is_shown_and_can_be_retried(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.refuse = (7, "PermissionDenied")
    sent = world.telegram.send(topic, "again")
    note = (await eventually(world.telegram.notes))[0]
    assert "PermissionDenied" in note.text and note.reply_to == sent
    world.bale.refuse = None
    world.telegram.press(note, "Try again")
    await eventually(lambda: world.bale.texts(SARA) == ["hello", "again"])
    await eventually(lambda: not world.telegram.notes())
    assert world.telegram.reactions[sent] == "👍"


def test_the_last_check_reads_the_chat_again(tmp_path):
    """Even if a queued row outlives the choice or points elsewhere, it is not sent."""
    store = Store(tmp_path / "db")
    chat = store.discover(SARA, 1, incoming=True)
    store.classify(chat.id, PeerInfo("Sara", 1))
    store.set_topic(chat.id, 5)
    store.enable(chat.id)
    item = store.outgoing(store.enqueue(store.conversation(chat.id), 1, 11, "x", None, None, ""))
    item.peer_id = OMID.id
    assert store.begin_send(item) == "off"
    item.peer_id = SARA.id
    item.text = "older text"
    assert store.begin_send(item) == "changed"
    item.text = "x"
    store._run("UPDATE conversations SET state = 'ignored'")
    assert store.begin_send(item) == "off"
    store.close()


def test_a_database_is_tied_to_its_accounts(tmp_path):
    store = Store(tmp_path / "db")
    store.bind(f"1:{OWNER}:2")
    store.bind(f"1:{OWNER}:2")
    with pytest.raises(IdentityMismatch):
        store.bind(f"1:{OWNER}:3")
    assert (tmp_path / "db").stat().st_mode & 0o077 == 0
    store.close()
