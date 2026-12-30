"""Parts that need no servers: wire format, text splitting, logs, settings, storage, pacing."""

from __future__ import annotations

import asyncio
import logging
import random
import re
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiobale.client.session.aiohttp import AiohttpSession
from aiobale.logger import logger as aiobale_logger
from fake_bale import token
from pb import pb

from bale_inbox import config, lanes, log, render
from bale_inbox.bale.models import (
    CHAT_SUPERGROUP,
    BaleMessage,
    Content,
    Media,
    Peer,
    PeerInfo,
    Quote,
    parse_content,
    parse_group,
    parse_update,
    parse_user,
)
from bale_inbox.bale.wire import Message, WireError
from bale_inbox.store import Chip, Conversation, Store
from bale_inbox.telegram import TEXT_LIMIT, Pacer, Telegram, TelegramUnavailable, utf16

LETTERS = "ابپتثجچحخدذرزژسشصضطظعغفقکگلمنوهی \u200c\n🌿😂👍🏽abc012"
TOKEN = "123456789:" + "A" * 35  # synthetic


def corpus(count: int) -> list[str]:
    rng = random.Random(7)
    odd = ["\x08a", "J\x00", "\n\x02hi", "🌿", "0", "\u200f", "  ", "a" * 5000]
    return odd + ["".join(rng.choices(LETTERS, k=rng.randint(1, 30))) for _ in range(count)]


# ---- wire ----


def test_every_text_survives_the_wire():
    for text in corpus(3000):
        content = parse_content(Message(pb({15: {1: text}})))
        assert (content.kind, content.text) == ("text", text)


def test_aiobale_alone_would_misread_some_texts():
    """Why this project reads frames itself. If this fails, that reason is gone."""
    session = AiohttpSession()
    misread = 0
    for text in corpus(3000):
        try:
            decoded = session.decoder(pb({15: {1: text}}))
            misread += decoded["15"]["1"] != text
        except Exception:
            misread += 1
    assert misread > 0


def test_broken_frames_raise_only_wire_errors():
    rng = random.Random(3)
    good = pb({15: {1: "سلام 🌿"}, 4: {1: 5, 2: 7, 4: "a.jpg", 7: {1: {1: 1, 2: 2}}}})
    for _ in range(5000):
        data = bytearray(good[: rng.randint(0, len(good))])
        for _ in range(rng.randint(0, 3)):
            if data:
                data[rng.randrange(len(data))] = rng.randrange(256)
        for parse in (parse_content, parse_update, parse_user, parse_group):
            try:
                parse(Message(bytes(data)))
            except WireError:
                pass


@pytest.mark.parametrize(
    ("user", "excluded"),
    [
        ({1: 5, 3: "Sara", 20: {1: 1}}, None),
        ({1: 5, 3: "Sara"}, None),
        ({1: 5, 3: "Helper", 7: {1: 1}}, "bot"),
        ({1: 5, 3: "Helper", 20: {1: 4}}, "bot"),
        ({1: 5, 3: "Bank", 20: {1: 1, 2: 1}}, "service account"),
        ({1: 5, 3: "Gone", 16: {1: 1}}, "deleted account"),
    ],
)
def test_who_is_never_offered(user, excluded):
    assert parse_user(Message(pb(user)))[1].excluded == excluded


def test_groups_and_channels():
    group = parse_group(Message(pb({1: 5, 3: "Family", 18: {1: 2}})))
    large = parse_group(Message(pb({1: 5, 3: "Alumni", 7: 2, 18: {1: 5}})))
    channel = parse_group(Message(pb({1: 5, 3: "News", 7: 1, 18: {1: 3}})))
    assert (group.excluded, large.excluded, channel.excluded) == (None, None, "channel")
    assert large.chat_type == CHAT_SUPERGROUP


# ---- text ----


def test_split_text_joins_back_to_the_original():
    head = render.Rich().add("Omid", "bold").add("\n")
    for body in ("🌿" * 9000, "word " * 3000, "خط\n" * 4000, "x"):
        parts = render.text_parts(head, body)
        assert "".join(p.text for p, _ in parts) == head.text + body
        assert all(p.text.strip() and utf16(p.text) <= TEXT_LIMIT for p, _ in parts)
        assert [len(head.text) + reached for _, reached in parts] == [
            sum(len(p.text) for p, _ in parts[: n + 1]) for n in range(len(parts))
        ]


def test_blank_space_never_becomes_its_own_message():
    body = "a" * 4090 + "\n" + " " * 5000
    parts = render.text_parts(render.Rich(), body)
    assert [(p.text.strip(), reached) for p, reached in parts] == [("a" * 4090, len(body))]


# ---- logs ----


def test_logs_hide_tokens_and_exception_text(capsys):
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    try:
        log.configure("INFO")
        try:
            raise ValueError("private message text")
        except ValueError:
            url = f"https://api.telegram.org/bot{TOKEN}/getMe"
            logging.getLogger("test").exception("Failed with %s and %s", url, token())
            aiobale_logger.exception("Error while validating Update")
        sys.stderr.flush()
        written = capsys.readouterr().err
    finally:
        root.handlers[:] = handlers
        root.setLevel(level)
    assert "ValueError at test_units.py" in written and written.count("<redacted>") == 2
    assert not re.search("private message text|AAAA|eyJ", written)


async def test_network_errors_do_not_carry_the_bot_token():
    telegram = Telegram(TOKEN, 777, base="http://127.0.0.1:9", pacer=Pacer(1e6, 10))
    try:
        with pytest.raises(TelegramUnavailable) as caught:
            await telegram.call("getMe")
    finally:
        await telegram.close()
    assert "AAAA" not in str(caught.value) and caught.value.__suppress_context__


# ---- settings ----


def write_config(directory, **changes) -> None:
    values = {"TELEGRAM_BOT_TOKEN": TOKEN, "TELEGRAM_OWNER_ID": "777"} | changes
    path = directory / "config.env"
    path.write_text("".join(f"{key}={value}\n" for key, value in values.items()))
    path.chmod(0o600)


def test_settings_have_defaults(tmp_path):
    write_config(tmp_path, BALE_EXCLUDED_USER_IDS="5, 6")
    loaded = config.load(tmp_path)
    assert (loaded.owner, loaded.catch_up, loaded.excluded_users) == (777, 500, {5, 6})


@pytest.mark.parametrize(
    "changes",
    [
        {"TELEGRAM_OWNER_ID": ""},
        {"TELEGRAM_OWNER_ID": "@someone"},
        {"TELEGRAM_OWNER_ID": "-100777"},
        {"TELEGRAM_BOT_TOKEN": ""},
        {"BALE_EXCLUDED_USER_IDS": "sara"},
        {"SWEEP_SECONDS": "5"},
    ],
)
def test_wrong_settings_stop_the_start(tmp_path, changes):
    write_config(tmp_path, **changes)
    with pytest.raises(config.ConfigError) as caught:
        config.load(tmp_path)
    assert "AAAA" not in str(caught.value)


def test_people_are_synced_without_asking_only_if_told_so(tmp_path):
    write_config(tmp_path)
    assert config.load(tmp_path).auto_sync_people is False
    write_config(tmp_path, AUTO_SYNC_PEOPLE="Yes")
    assert config.load(tmp_path).auto_sync_people is True
    write_config(tmp_path, AUTO_SYNC_PEOPLE="maybe")
    with pytest.raises(config.ConfigError, match="yes or no"):
        config.load(tmp_path)


def test_readable_settings_file_is_refused(tmp_path):
    write_config(tmp_path)
    (tmp_path / "config.env").chmod(0o644)
    with pytest.raises(config.ConfigError, match="chmod 600"):
        config.load(tmp_path)


def test_the_example_file_loads_once_filled_in(tmp_path):
    example = (config.Path(__file__).parent.parent / "config.example.env").read_text()
    path = tmp_path / "config.env"
    path.write_text(example)
    path.chmod(0o600)
    with pytest.raises(config.ConfigError):
        config.load(tmp_path)
    filled = re.sub("(?m)^TELEGRAM_BOT_TOKEN=.*", f"TELEGRAM_BOT_TOKEN={TOKEN}", example)
    path.write_text(re.sub("(?m)^TELEGRAM_OWNER_ID=.*", "TELEGRAM_OWNER_ID=777", filled))
    defaults = config.Config(home=tmp_path, bot_token=TOKEN, owner=777)
    assert config.load(tmp_path) == defaults


# ---- storage ----


def test_delivered_text_leaves_the_file(tmp_path):
    """Many rows of mixed sizes, so that SQLite moves them between pages."""
    rng = random.Random(1)
    path = tmp_path / "bridge.sqlite3"
    store = Store(path)
    store._db.execute("PRAGMA synchronous = OFF")  # the disk flush is not under test
    chat = store.discover(Peer(1, 2001), 1, incoming=True)
    store.classify(chat.id, PeerInfo("Sara", 1))
    store.enable(chat.id)
    store.set_topic(chat.id, 5)
    ids = rng.sample(range(10**15, 10**16), 1500)
    for date, bale_id in enumerate(ids, start=10):
        content = Content("text", "PRIVATE" * rng.choice([1, 4, 30, 900]))
        message = BaleMessage(bale_id, 2001, date, content)
        assert store.ingest(store.conversation(chat.id), [message], 1001) == 1
        if rng.random() < 0.95:
            store.mark_shown(store.next_queued(chat.id), 5, date, 1, last=True)
    assert b"PRIVATE" in path.read_bytes()
    while item := store.next_queued(chat.id):
        store.mark_shown(item, 5, item.date, 1, last=True)
    store.tidy()
    files = b"".join(p.read_bytes() for p in tmp_path.iterdir())
    store.close()
    assert b"PRIVATE" not in files


def test_the_file_is_rewritten_only_after_text_was_cleared(tmp_path):
    store = Store(tmp_path / "bridge.sqlite3")
    statements: list[str] = []
    store._db.set_trace_callback(statements.append)
    store.tidy()
    store.set("swept", 5)
    store.tidy()
    assert statements.count("VACUUM") == 1
    chat = store.discover(Peer(1, 2001), 1, incoming=True)
    store.classify(chat.id, PeerInfo("Sara", 1))
    store.ignore(chat.id)
    store.tidy()
    store.close()
    assert statements.count("VACUUM") == 2


def test_private_files(tmp_path):
    Store(tmp_path / "bridge.sqlite3").close()
    assert (tmp_path / "bridge.sqlite3").stat().st_mode & 0o077 == 0


# ---- pacing ----


@pytest.fixture
def clock(monkeypatch):
    """The pacer's own time. Only its waits move it."""
    now = [1000.0]

    async def sleep(seconds: float) -> None:
        now[0] += seconds

    monkeypatch.setattr("bale_inbox.telegram.time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr("bale_inbox.telegram.asyncio.sleep", sleep)
    return now


async def test_pacer_allows_a_burst_then_slows_down(clock):
    pacer = Pacer(rate=2, burst=3)
    for _ in range(3):
        await pacer.wait()
    assert clock == [1000]
    await pacer.wait()
    assert clock == [1000.5]


async def test_pacer_waits_as_long_as_telegram_asks(clock):
    pacer = Pacer()
    pacer.block(30)
    await pacer.wait()
    assert clock == [1030]


# ---- lanes ----


async def test_closed_lanes_start_nothing():
    work = AsyncMock(return_value=None)
    lane = lanes.Lanes("test", work)
    await lane.close()
    lane.kick(1)
    await asyncio.sleep(0)
    work.assert_not_called()


async def test_a_kick_during_a_failure_brings_the_next_try_forward(monkeypatch):
    monkeypatch.setattr(lanes, "backoff", lambda failures, limit: 200.0)
    lane = lanes.Lanes("test", AsyncMock())

    async def fail(key: int) -> None:
        lane.kick(key)
        raise ValueError

    lane._work, waits = fail, []
    kick = lane.kick
    lane.kick = lambda key, delay=0: (waits.append(delay), kick(key, delay))
    lane.kick(1)
    await asyncio.gather(*lane._running.values())
    await lane.close()
    assert waits == [0, 0, 1.0]


# ---- what the owner reads ----


def conversation(store: Store, peer: Peer):
    return store.discover(peer, 1, incoming=True)


def copy_of(message: BaleMessage, quote_known: bool = False) -> render.Copy:
    store = Store(":memory:")
    try:
        return render.bale_message(conversation(store, Peer(1, 2001)), message, 1, "", quote_known)
    finally:
        store.close()


def test_a_forwarded_message_shows_what_was_forwarded():
    quote = Quote(4, 2002, 8, Content("text", "the original"))
    copy = copy_of(BaleMessage(5, 2001, 9, Content("empty"), quote))
    assert (copy.head.text, copy.body) == ("Forwarded\n", "the original")


def test_a_blank_message_is_announced():
    assert copy_of(BaleMessage(5, 2001, 9, Content("text", " \n"))).body == "[Blank message]"


@pytest.mark.parametrize(
    ("content", "line"),
    [
        (Content("empty"), "[A message that is only on Bale]"),
        (Content("text", "a  b\nc"), "a b c"),
        (Content("text", "x" * 121), "x" * 120 + "…"),
        (Content("media", "", Media("gif", 1, 2)), "[GIF]"),
        (Content("media", "look", Media("photo", 1, 2)), "[photo] look"),
        (Content("text", " "), "[message]"),
    ],
)
def test_a_quote_is_shown_in_one_line(content, line):
    message = BaleMessage(5, 2001, 9, Content("text", "yes"), Quote(4, 2002, 8, content))
    assert copy_of(message).head.text == line + "\n"
    assert copy_of(message, quote_known=True).head.text == ""


def test_reactions_without_room_for_names_show_counts():
    chips = [Chip("❤", 2, ["Sara", "Omid"]), Chip("🔥", 1, ["Sara"])]
    assert render.reaction_text(chips, 8) == "❤ 2\n🔥 1"
    assert render.reaction_text(chips, 5) == "❤ 2\n"


def test_a_cut_never_splits_a_character():
    assert render._cut("🌿🌿🌿", 5) == "🌿🌿"
    assert render._cut("ab cdef", 5) == "ab "


# ---- decisions in storage ----


@pytest.fixture
def store():
    store = Store(":memory:")
    yield store
    store.close()


def enabled(store: Store, topic: int | None = 5) -> Conversation:
    chat = conversation(store, Peer(1, 2001))
    store.classify(chat.id, PeerInfo("Sara", 1))
    if topic:
        store.set_topic(chat.id, topic)
    store.enable(chat.id)
    current = store.conversation(chat.id)
    assert current
    return current


def test_a_database_of_a_later_version_is_refused(tmp_path):
    path = tmp_path / "bridge.sqlite3"
    newer = sqlite3.connect(path)
    newer.execute("PRAGMA user_version = 99")
    newer.close()
    with pytest.raises(RuntimeError, match="version 99 is not supported"):
        Store(path)


def test_only_the_current_topic_can_be_forgotten(store):
    chat = enabled(store)
    message = BaleMessage(11, 2001, 9, Content("text", "long"))
    store.ingest(chat, [message], 1001)
    store.mark_shown(store.next_queued(chat.id), 5, 40, 2, last=False)
    store.forget_topic(chat.id, 4)
    assert store.conversation(chat.id).topic_id == 5
    assert store.next_queued(chat.id).progress == 2


def test_decisions_about_an_unknown_chat_change_nothing(store):
    assert store.enable(99) is False and store.ignore(99) is False


def test_the_start_belongs_to_the_decision_it_was_read_for(store):
    seen = enabled(store)
    store.ignore(seen.id)
    store.enable(seen.id)
    before = store.conversation(seen.id)
    store.settle(seen, 10**9)  # read before the owner decided again
    assert store.conversation(seen.id) == before and store.reopened(seen.id)


def test_a_notice_is_not_repeated(store):
    for text in ("one", "two", "one"):
        store.tell(7, text)
    assert store.notice(7) == "one\ntwo"


def test_a_sent_message_without_a_topic_has_no_copy_to_quote(store):
    chat = enabled(store, topic=None)
    outbox_id = store.enqueue(chat, 60, 21, "x", None, None, "seen")
    store.mark_sent(outbox_id, 9, 1001)
    assert store.outgoing(outbox_id).state == "sent" and store.knows(chat.id, 21)
    assert store.bale_reference(chat.id, 60) is None


def test_waiting_is_shown_once(store):
    chat = enabled(store)
    outbox_id = store.enqueue(chat, 60, 21, "x", None, None, "seen")
    assert store.show_waiting(chat.id) == [outbox_id]
    assert store.show_waiting(chat.id) == []


def test_a_failure_after_opting_out_keeps_no_text(store):
    chat = enabled(store)
    outbox_id = store.enqueue(chat, 60, 21, "private", None, None, "seen")
    store._run("UPDATE conversations SET epoch = epoch + 1")
    store.fail(outbox_id, "refused")
    item = store.outgoing(outbox_id)
    assert (item.state, item.text, item.error) == ("cancelled", "", "refused")


def test_a_message_that_may_have_left_cannot_be_cancelled(store):
    chat = enabled(store)
    outbox_id = store.enqueue(chat, 60, 21, "x", None, None, "seen")
    assert store.begin_send(store.outgoing(outbox_id)) == "go"
    assert store.cancel(outbox_id, "You cancelled it.") is False
    assert store.outgoing(outbox_id).state == "sending"
