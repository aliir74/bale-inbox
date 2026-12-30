"""What single Telegram updates may do, without any server."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from fake_bale import SARA
from fake_telegram import FakeTelegram

from bale_inbox.bale.models import PeerInfo
from bale_inbox.intake import Action, Intake
from bale_inbox.store import Store

TOPIC = 5


class Desk:
    """The owner's Telegram and one synced chat."""

    def __init__(self) -> None:
        self.store = Store(":memory:")
        chat = self.store.discover(SARA, 1, incoming=True)
        self.store.classify(chat.id, PeerInfo("Sara", 1))
        self.store.set_topic(chat.id, TOPIC)
        self.store.enable(chat.id)
        self.chat_id = chat.id
        self.phone = FakeTelegram()
        self._intake = Intake(self.store, 777)
        self._updates = 0

    def feed(self, **update: object) -> list[Action]:
        self._updates += 1
        return self._intake.handle({"update_id": self._updates, **update}, True)

    def say(self, topic: int | None, text: str) -> list[Action]:
        return self.feed(message=self.phone.message(topic, text=text))


@pytest.fixture
def desk() -> Iterator[Desk]:
    desk = Desk()
    yield desk
    desk.store.close()


def test_a_broken_update_from_someone_else_gets_no_answer(desk: Desk) -> None:
    broken = {"message_id": 5, "from": {"id": 1}, "chat": "odd"}
    assert desk.feed(message=broken | {"from": "odd", "chat": {}}) == []
    assert desk.feed(callback_query={"message": {"chat": "odd"}}) == []
    assert desk.feed(message="odd") == []
    assert desk.store.get("offset") == "4"
    assert desk.store.statuses_to_show() == []


def test_telegrams_own_notices_are_not_sent(desk: Desk) -> None:
    notice = desk.phone.message(TOPIC, pinned_message={"message_id": 1})
    assert desk.feed(message=notice) == []
    assert desk.store.counts()["to_bale"] == 0


def test_an_edit_of_an_unknown_message_does_nothing(desk: Desk) -> None:
    assert desk.feed(edited_message=desk.phone.message(TOPIC, text="new")) == []


def test_an_edit_of_a_failed_message_ends_it(desk: Desk) -> None:
    message = desk.phone.message(TOPIC, text="old")
    desk.feed(message=message)
    item = desk.store.outgoing_by_telegram(message["message_id"])
    assert item
    desk.store.fail(item.id, "refused")
    assert desk.feed(edited_message=message | {"text": "new"}) == [
        Action("status", (item.id, False))
    ]
    item = desk.store.outgoing(item.id)
    assert item and (item.state, item.text) == ("cancelled", "")
    assert "Send it again as a new message" in item.error


@pytest.mark.parametrize(
    ("topic", "commands", "answer"),
    [
        (None, ["/sync"], "Use this command in a chat's topic."),
        (99, ["/read"], "Use this command in a chat's topic."),
        (TOPIC, ["/sync"], "This chat is already synced."),
        (TOPIC, ["/ignore", "/ignore"], "This chat is already ignored."),
    ],
)
def test_commands_that_change_nothing_say_so(
    desk: Desk, topic: int | None, commands: list[str], answer: str
) -> None:
    actions = [desk.say(topic, command) for command in commands][-1]
    assert [action.kind for action in actions] == ["say"]
    assert actions[0].args[0] == answer
