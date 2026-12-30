"""The Bale connection and parser on answers a real server should not give, but could."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import aiohttp
import pytest
from aiobale.methods import LoadUsers
from fake_bale import FAMILY, SARA, text, token
from pb import pb

from bale_inbox.bale.client import BaleUser
from bale_inbox.bale.models import (
    Content,
    Peer,
    parse_content,
    parse_dialog,
    parse_message,
    parse_reactions,
    parse_update,
    parse_user,
)
from bale_inbox.bale.session import BaleError, BaleSession, NoAnswer, NotConnected, Refused
from bale_inbox.bale.wire import Message

BROKEN = b"\xff"  # no valid message


def user_answering(answer: dict) -> BaleUser:
    """A client whose server gives this one answer."""
    user = BaleUser(token=token())
    user.session._exchange = AsyncMock(return_value=Message(pb(answer)))
    return user


def test_a_client_needs_a_saved_login(tmp_path: Path) -> None:
    with pytest.raises(BaleError, match="bale-inbox login"):
        BaleUser(tmp_path / "missing.bale")


async def test_an_unreadable_message_does_not_hide_the_others(
    caplog: pytest.LogCaptureFixture,
) -> None:
    good, odd = {1: SARA.id, 2: 5, 3: 9, 4: text("hi")}, {1: SARA.id, 2: 6, 4: BROKEN}
    messages = await user_answering({2: {1: [odd, good]}}).history(SARA)
    assert [(m.id, m.content.kind) for m in messages] == [(6, "unsupported"), (5, "text")]
    assert caplog.text == ""


async def test_an_unreadable_list_of_people_is_no_answer() -> None:
    with pytest.raises(NoAnswer, match="unreadable"):
        await user_answering({2: {1: BROKEN}}).reactors(SARA, 5, 9, "❤")


@pytest.mark.parametrize("answer", [{2: BROKEN}, {1: BROKEN}])
async def test_an_unreadable_answer_is_no_answer(answer: dict) -> None:
    with pytest.raises(NoAnswer, match="unreadable"):
        await user_answering(answer).dialogs()


@pytest.mark.parametrize(
    ("peer", "answer"),
    [(SARA, {2: {1: [{1: 9, 3: "Someone else"}]}}), (FAMILY, {2: {1: {1: 9}}}), (FAMILY, {})],
)
async def test_a_chat_is_never_described_by_guess(peer: Peer, answer: dict) -> None:
    with pytest.raises(NoAnswer, match="did not describe"):
        await user_answering(answer).describe(peer)


async def test_a_failed_upload_is_no_answer(tmp_path: Path) -> None:
    user = BaleUser(token=token())
    user._client.upload_file = AsyncMock(side_effect=aiohttp.ClientPayloadError)
    (tmp_path / "a").write_bytes(b"a")
    with pytest.raises(NoAnswer, match="ClientPayloadError"):
        await user.upload(tmp_path / "a", "a", "text/plain", SARA, 1, "file")


async def test_a_refused_file_request_is_reported() -> None:
    user = user_answering({1: {1: 7, 2: "PermissionDenied"}})
    with pytest.raises(Refused) as caught:
        await user.session.make_request(LoadUsers(peers=[]))
    assert (caught.value.code, caught.value.final) == (7, True)


# ---- the session ----


class Socket:
    """A WebSocket that yields these frames and never answers."""

    closed = False

    def __init__(self, *frames: SimpleNamespace) -> None:
        self._frames = frames
        self.send_bytes = AsyncMock()

    async def __aiter__(self) -> AsyncIterator[SimpleNamespace]:
        for frame in self._frames:
            yield frame


@pytest.fixture
def session() -> BaleSession:
    return BaleSession(Mock(), Mock())


async def test_a_reconnect_keeps_the_http_session_of_running_uploads(session: BaleSession) -> None:
    http = SimpleNamespace(closed=False, ws_connect=AsyncMock(return_value=Socket()))
    session.session = http
    await session.connect(token())
    assert session.session is http
    http.ws_connect.assert_awaited_once()


async def test_the_clock_is_unknown_without_a_session(session: BaleSession) -> None:
    assert await session.clock() is None


async def test_only_binary_frames_are_read(session: BaleSession) -> None:
    push = pb({2: {1: {1: {55: {1: {1: 1, 2: SARA.id}, 2: SARA.id, 3: 9, 4: 5}}}}})
    session.ws = Socket(
        SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data="hello"),
        SimpleNamespace(type=aiohttp.WSMsgType.BINARY, data=push),
    )
    await session.listen()
    session._on_hint.assert_called_once()
    with pytest.raises(NotConnected):
        await session.ping(1)


def test_frames_that_say_nothing_are_ignored(
    session: BaleSession, caplog: pytest.LogCaptureFixture
) -> None:
    session.feed(pb({9: {1: 1}}))
    session.feed(pb({4: {1: 77}}))  # an answer that nobody waits for
    assert caplog.text == ""
    session.feed(BROKEN)
    assert "could not be read" in caplog.text
    session._on_hint.assert_not_called()


async def test_an_answer_after_the_end_of_a_request_is_dropped(session: BaleSession) -> None:
    loop = asyncio.get_running_loop()
    ended, lost, waiting = loop.create_future(), loop.create_future(), loop.create_future()
    ended.cancel()
    lost.cancel()
    session._pending_requests = {5: ended}
    session.feed(pb({1: {3: 5}}))
    session._pending_requests = {6: lost, 7: waiting}
    session.fail_pending()
    assert ended.cancelled() and lost.cancelled()
    with pytest.raises(NoAnswer, match="connection lost"):
        await waiting


async def test_a_request_without_an_answer_ends(session: BaleSession) -> None:
    session.ws, session._running = Socket(), True
    with pytest.raises(NoAnswer, match="TimeoutError"):
        await session.ping(0.01)
    assert session._pending_requests == {}


# ---- the parser ----


def test_a_message_with_buttons_shows_its_content() -> None:
    assert parse_content(Message(pb({13: {1: text("menu")}}))) == Content("text", "menu")


def test_a_message_without_content_is_empty() -> None:
    assert parse_message(Message(pb({1: 2, 2: 3, 3: 4}))).content == Content("empty")


def test_unreadable_parts_leave_the_rest_of_a_message() -> None:
    message = parse_message(Message(pb({1: 2, 2: 3, 3: 4, 4: BROKEN, 8: BROKEN})))
    assert (message.id, message.sender_id, message.date) == (3, 2, 4)
    assert message.content == Content("unsupported") and message.quote is None


def test_an_unreadable_preview_leaves_the_chat_in_the_list() -> None:
    dialog = parse_dialog(Message(pb({1: {1: 1, 2: SARA.id}, 3: 9, 4: 2, 5: 3, 7: BROKEN})))
    assert (dialog.peer, dialog.date, dialog.service) == (SARA, 9, False)


def test_reactions_that_nobody_holds_are_left_out() -> None:
    rows = [{2: "❤", 3: 0}, {3: 2}, {2: "🔥", 3: {1: 2}}]
    assert parse_reactions(Message(pb({1: 5, 3: rows}))) == (5, [("🔥", 2)])


def test_an_unknown_type_of_chat_is_not_changed() -> None:
    hint = parse_update(Message(pb({55: {1: {1: 9, 2: 8}, 4: 5}})))
    assert hint and hint.peer == Peer(9, 8)


def test_an_unknown_type_of_account_is_left_out() -> None:
    _, info = parse_user(Message(pb({1: 5, 3: "Desk", 20: {1: 9}})))
    assert info.excluded == "service account"


def test_wrapped_values_that_cannot_be_read_have_a_fallback() -> None:
    message = Message(pb({3: BROKEN, 4: b"\n\xff"}))
    assert message.loose_int(3) == 0
    assert message.loose_text(4) == "\n\ufffd"
