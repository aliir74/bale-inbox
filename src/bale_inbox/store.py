"""Durable state. Every decision, queue and id mapping survives a restart.

Two rules hold throughout:

* Message text is stored only for enabled chats, and only until it is delivered.
* An outbox row carries its own destination and the chat's epoch, copied when the owner
  pressed Send. Both are checked against the chat again before it is sent.
"""

from __future__ import annotations

import json
import os
import secrets
import sqlite3
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, NamedTuple

from .bale.models import BaleMessage, Content, Media, Peer, PeerInfo, Quote

SCHEMA_VERSION = 2

REACTIONS = """
CREATE TABLE reactions (
    conversation_id INTEGER NOT NULL REFERENCES conversations (id),
    bale_id INTEGER NOT NULL,
    found TEXT NOT NULL,                  -- on Bale: [[emoji, count, [names]]]
    shown TEXT NOT NULL DEFAULT '[]',     -- the same, as Telegram shows it
    note_id INTEGER,                      -- the reply that shows them under an owner's message
    PRIMARY KEY (conversation_id, bale_id)
);
"""

SCHEMA = f"""
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;

CREATE TABLE conversations (
    id INTEGER PRIMARY KEY,
    peer_type INTEGER NOT NULL,
    peer_id INTEGER NOT NULL,
    chat_type INTEGER NOT NULL DEFAULT 0,
    title TEXT NOT NULL DEFAULT '',
    -- quiet: only the owner's own messages so far.  new: not classified yet.
    -- pending: the owner was asked.  excluded: bot, service account or channel.
    state TEXT NOT NULL CHECK (state IN
        ('quiet', 'new', 'pending', 'enabled', 'ignored', 'excluded')),
    since INTEGER NOT NULL,               -- read history from this Bale date on
    heard INTEGER NOT NULL DEFAULT 0,     -- newest Bale date announced in this chat
    trim_own INTEGER NOT NULL DEFAULT 1,  -- skip own messages before the first incoming one
    dirty INTEGER NOT NULL DEFAULT 0,     -- history has something new; counts requests
    floor INTEGER NOT NULL,               -- messages before this date are never copied
    hidden_before INTEGER NOT NULL DEFAULT 0,  -- the chat was ignored until this date
    epoch INTEGER NOT NULL DEFAULT 0,     -- counts decisions; work from an older one is void
    nonce TEXT NOT NULL,                  -- changes with every decision, so old buttons die
    topic_id INTEGER UNIQUE,
    panel_id INTEGER,                     -- the message with the buttons
    panel_rev INTEGER NOT NULL DEFAULT 1,
    panel_shown INTEGER NOT NULL DEFAULT 0,
    read_wanted INTEGER NOT NULL DEFAULT 0,
    read_done INTEGER NOT NULL DEFAULT 0,
    UNIQUE (peer_type, peer_id)
);

CREATE TABLE messages (
    conversation_id INTEGER NOT NULL REFERENCES conversations (id),
    bale_id INTEGER NOT NULL,
    date INTEGER NOT NULL,
    sender_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'delivered', 'skipped')),
    payload TEXT,                         -- cleared on delivery
    attempts INTEGER NOT NULL DEFAULT 0,
    progress INTEGER NOT NULL DEFAULT 0,  -- how much of a long message Telegram already has
    PRIMARY KEY (conversation_id, bale_id)
);
CREATE INDEX messages_queue ON messages (conversation_id, date) WHERE state = 'queued';

CREATE TABLE links (
    telegram_id INTEGER PRIMARY KEY,
    conversation_id INTEGER NOT NULL,
    bale_id INTEGER NOT NULL,
    topic_id INTEGER NOT NULL
);
CREATE INDEX links_bale ON links (conversation_id, bale_id);

CREATE TABLE outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    telegram_id INTEGER NOT NULL UNIQUE,  -- one Telegram message is sent at most once
    topic_id INTEGER,
    conversation_id INTEGER REFERENCES conversations (id),
    epoch INTEGER,
    peer_type INTEGER,
    peer_id INTEGER,
    bale_id INTEGER UNIQUE,               -- chosen before the first attempt, never changed
    state TEXT NOT NULL CHECK (state IN
        ('queued', 'sending', 'uncertain', 'sent', 'failed', 'cancelled', 'rejected')),
    text TEXT NOT NULL DEFAULT '',
    file TEXT,
    uploaded TEXT,
    reply_to INTEGER,
    first_attempt INTEGER,
    last_attempt INTEGER,                 -- when the last attempt ended, as far as known
    attempts INTEGER NOT NULL DEFAULT 0,  -- sends that did not succeed
    checks INTEGER NOT NULL DEFAULT 0,    -- lookups in history since the last attempt
    not_before REAL NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    note_id INTEGER,
    show TEXT NOT NULL DEFAULT '',        -- the status the owner should see
    shown TEXT NOT NULL DEFAULT ''        -- the status the owner does see
);
CREATE INDEX outbox_active ON outbox (conversation_id, id)
    WHERE state IN ('queued', 'sending', 'uncertain');
CREATE INDEX outbox_status ON outbox (id) WHERE show != shown;

CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, fetched REAL NOT NULL);
{REACTIONS}"""


@dataclass(slots=True)
class Conversation:
    id: int
    peer_type: int
    peer_id: int
    chat_type: int
    title: str
    state: str
    since: int
    heard: int
    trim_own: int
    dirty: int
    floor: int
    hidden_before: int
    epoch: int
    nonce: str
    topic_id: int | None
    panel_id: int | None
    panel_rev: int
    panel_shown: int
    read_wanted: int
    read_done: int

    @property
    def peer(self) -> Peer:
        return Peer(self.peer_type, self.peer_id)


@dataclass(slots=True)
class Queued:
    """A Bale message waiting to be shown in Telegram."""

    conversation_id: int
    bale_id: int
    date: int
    sender_id: int
    state: str
    payload: str | None
    attempts: int
    progress: int

    def message(self) -> BaleMessage:
        data = json.loads(self.payload or "{}")
        quote = data.get("quote")
        return BaleMessage(
            self.bale_id,
            self.sender_id,
            self.date,
            _content(data["content"]),
            Quote(
                quote["message_id"], quote["sender_id"], quote["date"], _content(quote["content"])
            )
            if quote
            else None,
        )


@dataclass(slots=True)
class Outgoing:
    """An owner's Telegram message on its way to Bale."""

    id: int
    telegram_id: int
    topic_id: int | None
    conversation_id: int | None
    epoch: int | None
    peer_type: int | None
    peer_id: int | None
    bale_id: int | None
    state: str
    text: str
    file: str | None
    uploaded: str | None
    reply_to: int | None
    first_attempt: int | None
    last_attempt: int | None
    attempts: int
    checks: int
    not_before: float
    error: str
    note_id: int | None
    show: str
    shown: str


class Chip(NamedTuple):
    """One emoji under a message, and who chose it as far as Bale says."""

    emoji: str
    count: int
    names: list[str]


@dataclass(slots=True)
class Reacted:
    """A message whose reactions Telegram does not show correctly yet."""

    bale_id: int
    chips: list[Chip]
    telegram_id: int  # the end of its copy
    own: bool  # the owner wrote it in Telegram, so the bot cannot put buttons under it
    note_id: int | None


def _content(data: dict[str, Any]) -> Content:
    media = data.get("media")
    return Content(data["kind"], data["text"], Media(**media) if media else None)


def now_ms() -> int:
    return int(time.time() * 1000)


class IdentityMismatch(Exception):
    """The database belongs to another bot, owner or Bale account."""


class Store:
    def __init__(self, path: Path | str) -> None:
        if path != ":memory:":
            # Create the file with private permissions before SQLite opens it.
            os.close(os.open(path, os.O_CREAT | os.O_RDWR, 0o600))
            os.chmod(path, 0o600)
        self._db = sqlite3.connect(path, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        for pragma in (
            # Not WAL: its log would keep cleared message text until a later checkpoint.
            "journal_mode = TRUNCATE",
            "synchronous = FULL",  # a lost "sending" mark could cause a second send
            "foreign_keys = ON",
            "secure_delete = ON",
            "temp_store = MEMORY",
        ):
            self._db.execute(f"PRAGMA {pragma}")
        version = self._db.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            self._db.executescript(
                f"BEGIN; {SCHEMA} PRAGMA user_version = {SCHEMA_VERSION}; COMMIT;"
            )
        elif version == 1:
            self._db.executescript(f"BEGIN; {REACTIONS} PRAGMA user_version = 2; COMMIT;")
        elif version != SCHEMA_VERSION:
            raise RuntimeError(f"Database version {version} is not supported")
        self._cleared = True  # message text was cleared since the last tidy

    def close(self) -> None:
        self._db.close()

    def tidy(self) -> None:
        """Rewrite the file if message text was cleared.

        secure_delete alone is not enough: SQLite can leave a copy of cleared text in the
        unused part of a page when it moves rows between pages.
        """
        if self._cleared:
            self._db.execute("VACUUM")
            self._cleared = False

    @contextmanager
    def transaction(self) -> Generator[None]:
        if self._db.in_transaction:  # nested use joins the outer transaction
            yield
            return
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._db.execute("ROLLBACK")
            raise
        self._db.execute("COMMIT")

    def _run(self, sql: str, *args: Any) -> int:
        return self._db.execute(sql, args).rowcount

    def _one(self, sql: str, *args: Any) -> sqlite3.Row | None:
        return self._db.execute(sql, args).fetchone()

    def _all(self, sql: str, *args: Any) -> list[sqlite3.Row]:
        return self._db.execute(sql, args).fetchall()

    def _count(self, sql: str) -> int:
        row = self._one(sql)
        assert row  # COUNT always answers with one row
        return row[0]

    # ---- meta ----

    def get(self, key: str) -> str | None:
        row = self._one("SELECT value FROM meta WHERE key = ?", key)
        return row["value"] if row else None

    def set(self, key: str, value: object) -> None:
        self._run("INSERT OR REPLACE INTO meta VALUES (?, ?)", key, str(value))

    def bind(self, identity: str) -> None:
        """Tie the database to one bot, owner and account. Topic ids mean nothing elsewhere."""
        known = self.get("identity")
        if known is None:
            self.set("identity", identity)
        elif known != identity:
            raise IdentityMismatch

    def baseline(self) -> int:
        """Messages up to this date were there before the bridge and are never offered."""
        value = self.get("baseline")
        if value is None:
            value = str(now_ms())
            self.set("baseline", value)
        return int(value)

    # ---- conversations ----

    def conversation(self, conversation_id: int) -> Conversation | None:
        row = self._one("SELECT * FROM conversations WHERE id = ?", conversation_id)
        return Conversation(**row) if row else None

    def by_peer(self, peer: Peer) -> Conversation | None:
        row = self._one("SELECT * FROM conversations WHERE peer_type = ? AND peer_id = ?", *peer)
        return Conversation(**row) if row else None

    def by_topic(self, topic_id: int) -> Conversation | None:
        row = self._one("SELECT * FROM conversations WHERE topic_id = ?", topic_id)
        return Conversation(**row) if row else None

    def conversations(self, *states: str) -> list[Conversation]:
        marks = ", ".join("?" * len(states))
        rows = self._all(
            f"SELECT * FROM conversations WHERE state IN ({marks}) ORDER BY title, id",  # noqa: S608
            *states,
        )
        return [Conversation(**row) for row in rows]

    def discover(self, peer: Peer, since: int, *, incoming: bool) -> Conversation:
        """Record a chat the bridge has not offered yet. Ids and dates only, no content."""
        with self.transaction():
            self._run(
                "INSERT OR IGNORE INTO conversations"
                " (peer_type, peer_id, state, since, floor, nonce) VALUES (?, ?, 'quiet', ?, ?, ?)",
                *peer,
                since,
                since,
                _nonce(),
            )
            if incoming:
                self._run(
                    "UPDATE conversations SET state = 'new'"
                    " WHERE peer_type = ? AND peer_id = ? AND state = 'quiet'",
                    *peer,
                )
            else:
                self._run(
                    "UPDATE conversations SET since = MAX(since, ?), floor = MAX(floor, ?)"
                    " WHERE peer_type = ? AND peer_id = ? AND state = 'quiet'",
                    since,
                    since,
                    *peer,
                )
        conversation = self.by_peer(peer)
        assert conversation
        return conversation

    def classify(self, conversation_id: int, info: PeerInfo, *, enable: bool = False) -> None:
        """Leave the chat out, or ask the owner. `enable` is the owner's yes in the settings."""
        with self.transaction():
            classified = self._run(
                "UPDATE conversations SET state = ?, title = ?, chat_type = ?"
                " WHERE id = ? AND state = 'new'",
                "excluded" if info.excluded else "pending",
                "" if info.excluded else info.title,
                info.chat_type,
                conversation_id,
            )
            if classified and enable and not info.excluded:
                self.enable(conversation_id)

    def set_topic(self, conversation_id: int, topic_id: int) -> None:
        self._run("UPDATE conversations SET topic_id = ? WHERE id = ?", topic_id, conversation_id)

    def forget_topic(self, conversation_id: int, topic_id: int) -> None:
        """The topic was deleted in Telegram. Its id is dropped and never maps again."""
        with self.transaction():
            forgotten = self._run(
                "UPDATE conversations SET topic_id = NULL, panel_id = NULL, panel_shown = 0"
                " WHERE id = ? AND topic_id = ?",
                conversation_id,
                topic_id,
            )
            if forgotten:  # a message shown in part starts again in the new topic
                self._run(
                    "UPDATE messages SET progress = 0 WHERE conversation_id = ? AND state = 'queued'",
                    conversation_id,
                )

    def set_panel(self, seen: Conversation, panel_id: int) -> None:
        """This message shows `seen`. Void if the panel was moved in the meantime."""
        self._run(
            "UPDATE conversations SET panel_id = ?, panel_shown = ?"
            " WHERE id = ? AND topic_id = ? AND panel_id IS ?",
            panel_id,
            seen.panel_rev,
            seen.id,
            seen.topic_id,
            seen.panel_id,
        )

    def renew_panel(self, conversation_id: int) -> None:
        """Replace the panel with a new message and kill the buttons on the old one."""
        self._run(
            "UPDATE conversations SET panel_id = NULL, panel_shown = 0, nonce = ? WHERE id = ?",
            _nonce(),
            conversation_id,
        )

    def redraw_panels(self, version: int) -> None:
        """Show every panel again after an update of the bridge changed how panels look."""
        with self.transaction():
            if self.get("panels") != str(version):
                self._run("UPDATE conversations SET panel_rev = panel_rev + 1")
                self.set("panels", version)

    def ask_delete(self, conversation_id: int, *, below: bool = False) -> None:
        """Turn the panel into the question whether to delete the topic.

        `below` moves the panel to the end of the topic. The question is tied to the nonce, so
        any decision made meanwhile withdraws it.
        """
        with self.transaction():
            if below:
                self.renew_panel(conversation_id)
            conversation = self.conversation(conversation_id)
            assert conversation
            self.set(f"confirm:{conversation_id}", conversation.nonce)
            self._redraw(conversation_id)

    def confirming(self, conversation: Conversation) -> bool:
        """The panel asks whether to delete the topic."""
        return self.get(f"confirm:{conversation.id}") == conversation.nonce

    def keep_topic(self, conversation_id: int) -> None:
        with self.transaction():
            self._run("DELETE FROM meta WHERE key = ?", f"confirm:{conversation_id}")
            self._redraw(conversation_id)

    def _redraw(self, conversation_id: int) -> None:
        self._run(
            "UPDATE conversations SET panel_rev = panel_rev + 1 WHERE id = ?", conversation_id
        )

    def delete_topic(self, conversation_id: int) -> bool:
        """Opt out and give the topic up. The chat never points at it again.

        False while a message may be on its way to Bale: the topic is where the owner learns
        whether it arrived.
        """
        with self.transaction():
            conversation = self.conversation(conversation_id)
            assert conversation and conversation.topic_id
            if self._one(
                "SELECT 1 FROM outbox WHERE conversation_id = ? AND state IN ('sending', 'uncertain')",
                conversation_id,
            ):
                return False
            self.ignore(conversation_id)
            self.forget_topic(conversation_id, conversation.topic_id)
            self._run("DELETE FROM meta WHERE key = ?", f"confirm:{conversation_id}")
            self.set(f"delete_topic:{conversation.topic_id}", 1)
            self.set(f"title:{conversation.topic_id}", conversation.title)
            # There is no place left to show the state of a message from this topic.
            self._run(
                "UPDATE outbox SET shown = show, note_id = NULL WHERE topic_id = ?",
                conversation.topic_id,
            )
            return True

    def topics_to_delete(self) -> list[int]:
        rows = self._all("SELECT key FROM meta WHERE key GLOB 'delete_topic:*'")
        return [int(row["key"].split(":")[1]) for row in rows]

    def refuse_deletion(self, topic_id: int) -> None:
        """Telegram keeps the topic. The entry stays until the owner has been told."""
        self.set(f"delete_topic:{topic_id}", "refused")

    def deletion_refused(self, topic_id: int) -> bool:
        return self.get(f"delete_topic:{topic_id}") == "refused"

    def title_before(self, topic_id: int) -> str:
        """The name of the chat that gave this topic up."""
        return self.get(f"title:{topic_id}") or ""

    def topic_deleted(self, topic_id: int) -> None:
        self._run(
            "DELETE FROM meta WHERE key IN (?, ?)", f"delete_topic:{topic_id}", f"title:{topic_id}"
        )

    def enable(self, conversation_id: int) -> bool:
        """Opt in. The first yes catches up on waiting messages; a yes after Ignore does not."""
        with self.transaction():
            conversation = self.conversation(conversation_id)
            if not conversation or conversation.state not in ("pending", "ignored"):
                return False
            if conversation.state == "ignored":
                # Only a guess, from the last look at Bale's clock. Nothing is copied until `settle`
                # has corrected it with a fresh one.
                now = now_ms()
                start = max(now + self.bale_clock(), conversation.heard + 1)
                self.set(f"reopened:{conversation_id}", f"{now} {conversation.heard}")
                self._run(
                    "UPDATE conversations SET since = ?, floor = ?, hidden_before = ?, trim_own = 0"
                    " WHERE id = ?",
                    start,
                    start,
                    start,
                    conversation_id,
                )
            self._run(
                "UPDATE conversations SET state = 'enabled', epoch = epoch + 1, nonce = ?,"
                " dirty = dirty + 1, panel_rev = panel_rev + 1 WHERE id = ?",
                _nonce(),
                conversation_id,
            )
            return True

    def set_bale_clock(self, ahead: int) -> None:
        self.set("bale_ahead", ahead)

    def bale_clock(self) -> int:
        """How far Bale's clock was ahead of this one at most, in ms, at the last look."""
        return int(self.get("bale_ahead") or 0)

    def reopened(self, conversation_id: int) -> bool:
        """The chat is synced again after Ignore, and nothing is copied before `settle`."""
        return self.get(f"reopened:{conversation_id}") is not None

    def settle(self, seen: Conversation, ahead: int) -> None:
        """Start a chat that is synced again where every message is newer than that decision.

        `ahead` is how far Bale's clock is ahead of this one at most, read after the decision.
        The first guess counts too: this clock may have been set right in the meantime.
        """
        with self.transaction():
            current, value = self.conversation(seen.id), self.get(f"reopened:{seen.id}")
            if not current or not value or current.epoch != seen.epoch:
                return  # the owner decided again
            pressed, heard = map(int, value.split())
            start = max(current.floor, pressed + ahead, heard + 1)
            self._run(
                "UPDATE conversations SET since = ?, floor = ?, hidden_before = ? WHERE id = ?",
                start,
                start,
                start,
                seen.id,
            )
            self._run("DELETE FROM meta WHERE key = ?", f"reopened:{seen.id}")
            self._redraw(seen.id)

    def tell(self, conversation_id: int, text: str) -> None:
        """Keep a notice for the chat's topic until Telegram has it."""
        lines = (self.notice(conversation_id) or "").splitlines()
        if text not in lines:
            self.set(f"notice:{conversation_id}", "\n".join([*lines, text]))

    def notice(self, conversation_id: int) -> str | None:
        return self.get(f"notice:{conversation_id}")

    def told(self, conversation_id: int, text: str) -> None:
        """Telegram has this notice. One that grew in the meantime stays."""
        self._run("DELETE FROM meta WHERE key = ? AND value = ?", f"notice:{conversation_id}", text)

    def ignore(self, conversation_id: int) -> bool:
        """Opt out. Anything not delivered yet, in either direction, is dropped."""
        return self._close(conversation_id, "ignored", "pending", "enabled")

    def exclude(self, conversation_id: int) -> bool:
        """The owner excluded this chat in the settings after it was already known."""
        return self._close(
            conversation_id, "excluded", "quiet", "new", "pending", "enabled", "ignored"
        )

    def _close(self, conversation_id: int, state: str, *open_states: str) -> bool:
        self._cleared = True
        with self.transaction():
            conversation = self.conversation(conversation_id)
            if not conversation or conversation.state not in open_states:
                return False
            self._run(
                "UPDATE conversations SET state = ?, epoch = epoch + 1, nonce = ?, dirty = 0,"
                " read_wanted = 0, panel_rev = panel_rev + 1 WHERE id = ?",
                state,
                _nonce(),
                conversation_id,
            )
            self._run(
                "DELETE FROM meta WHERE key IN (?, ?)",
                f"notice:{conversation_id}",
                f"reopened:{conversation_id}",
            )
            self._run(
                "UPDATE messages SET state = 'skipped', payload = NULL"
                " WHERE conversation_id = ? AND state = 'queued'",
                conversation_id,
            )
            for row in self._all(
                "SELECT id FROM outbox WHERE conversation_id = ? AND state IN ('queued', 'failed')",
                conversation_id,
            ):
                self.drop(row["id"], "Syncing was turned off for this chat.")
            # A send in doubt keeps its id, to find out whether it arrived. It is never repeated.
            self._run(
                "UPDATE outbox SET text = '', file = NULL, uploaded = NULL"
                " WHERE conversation_id = ? AND state = 'uncertain'",
                conversation_id,
            )
            return True

    def hear(self, conversation_id: int, date: int) -> None:
        """Note that the chat has a message of this date. Nothing else about it is kept."""
        self._run(
            "UPDATE conversations SET heard = ? WHERE id = ? AND heard < ?",
            date,
            conversation_id,
            date,
        )

    def mark_dirty(self, conversation_id: int) -> None:
        self._run(
            "UPDATE conversations SET dirty = dirty + 1 WHERE id = ? AND state = 'enabled'",
            conversation_id,
        )

    def want_read(self, conversation_id: int) -> bool:
        """Ask to mark the chat read, up to the newest message in its current topic.

        Never past a message that is not shown yet. `since` is as far as history was read, so
        an own message sent after that point proves nothing about what came before it.
        """
        row = self._one(
            "SELECT MAX(m.date) AS date FROM messages m JOIN conversations c"
            " ON c.id = m.conversation_id WHERE c.id = ? AND m.state = 'delivered'"
            " AND m.date <= c.since AND m.date < COALESCE((SELECT MIN(date) FROM messages"
            " WHERE conversation_id = c.id AND state = 'queued'), m.date + 1)"
            " AND EXISTS (SELECT 1 FROM links l WHERE l.conversation_id = c.id"
            " AND l.bale_id = m.bale_id AND l.topic_id = c.topic_id)",
            conversation_id,
        )
        if not row or not row["date"]:
            return False
        return bool(
            self._run(
                "UPDATE conversations SET read_wanted = ? WHERE id = ? AND state = 'enabled'",
                row["date"],
                conversation_id,
            )
        )

    def read_finished(self, conversation_id: int, date: int, ok: bool) -> None:
        self._run(
            "UPDATE conversations SET read_wanted = CASE WHEN read_wanted = ? THEN 0"
            " ELSE read_wanted END, read_done = CASE WHEN ? THEN ? ELSE read_done END,"
            " panel_rev = panel_rev + 1 WHERE id = ?",
            date,
            ok,
            date,
            conversation_id,
        )

    # ---- Bale to Telegram ----

    def knows(self, conversation_id: int, bale_id: int) -> bool:
        return bool(
            self._one(
                "SELECT 1 FROM messages WHERE conversation_id = ? AND bale_id = ?",
                conversation_id,
                bale_id,
            )
        )

    def ingest(
        self, seen: Conversation, messages: list[BaleMessage], me: int, *, truncated: bool = False
    ) -> int | None:
        """Queue unseen messages and move the read position. Returns how many were queued.

        `seen` is the row the history request was based on. If the owner changed the
        decision while history was loading, nothing is stored and the result is None.
        """
        queued = 0
        with self.transaction():
            current = self.conversation(seen.id)
            if not current or current.state != "enabled" or current.epoch != seen.epoch:
                return None
            trim = bool(current.trim_own)
            newest = current.since
            for message in messages:
                newest = max(newest, message.date)
                if self.knows(seen.id, message.id):
                    continue
                if self._confirm_own(seen.id, message):
                    continue
                if message.sender_id != me and message.content.kind != "service":
                    trim = False
                skip = trim or message.content.kind == "service"
                quote = message.quote
                if quote and quote.date < current.hidden_before and message.content.kind != "empty":
                    # From the time the chat was ignored. A forward is different: someone chose
                    # to send that text again now.
                    quote = replace(quote, content=Content("empty"))
                payload = (
                    None
                    if skip
                    else json.dumps(
                        {
                            "content": asdict(message.content),
                            "quote": asdict(quote) if quote else None,
                        },
                        ensure_ascii=False,
                    )
                )
                self._run(
                    "INSERT INTO messages (conversation_id, bale_id, date, sender_id, state, payload)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    seen.id,
                    message.id,
                    message.date,
                    message.sender_id,
                    "skipped" if skip else "queued",
                    payload,
                )
                queued += not skip
            self._run(
                "UPDATE conversations SET since = ?, floor = ?, trim_own = 0,"
                " dirty = CASE WHEN dirty = ? THEN 0 ELSE dirty END WHERE id = ?",
                newest,
                # What the limit cut off must not come in later through the overlap.
                messages[0].date if truncated and messages else current.floor,
                seen.dirty,
                seen.id,
            )
        return queued

    def _confirm_own(self, conversation_id: int, message: BaleMessage) -> bool:
        """A message the bridge sent came back in history. That proves delivery, not news."""
        row = self._one(
            "SELECT id FROM outbox WHERE bale_id = ? AND conversation_id = ?",
            message.id,
            conversation_id,
        )
        if not row:
            return False
        self.mark_sent(row["id"], message.date, message.sender_id)
        return True

    def next_queued(self, conversation_id: int) -> Queued | None:
        row = self._one(
            "SELECT * FROM messages WHERE conversation_id = ? AND state = 'queued'"
            " ORDER BY date, bale_id LIMIT 1",
            conversation_id,
        )
        return Queued(**row) if row else None

    def queued(self, conversation_id: int) -> int:
        row = self._one(
            "SELECT COUNT(*) AS n FROM messages WHERE conversation_id = ? AND state = 'queued'",
            conversation_id,
        )
        return row["n"] if row else 0

    def count_attempt(self, item: Queued) -> int:
        self._run(
            "UPDATE messages SET attempts = attempts + 1 WHERE conversation_id = ? AND bale_id = ?",
            item.conversation_id,
            item.bale_id,
        )
        return item.attempts + 1

    def drop_media(self, item: Queued, text: str) -> None:
        """The media cannot be copied. From now on the message is this text."""
        data = json.loads(item.payload or "{}")
        forwarded = data["content"]["kind"] == "empty" and data["quote"]
        (data["quote"] if forwarded else data)["content"] = asdict(Content("text", text))
        self._run(
            "UPDATE messages SET payload = ?"
            " WHERE conversation_id = ? AND bale_id = ? AND state = 'queued'",
            json.dumps(data, ensure_ascii=False),
            item.conversation_id,
            item.bale_id,
        )

    def mark_shown(
        self, item: Queued, topic_id: int, telegram_id: int, progress: int, *, last: bool
    ) -> None:
        """Telegram has one more part of a message, so it is never sent again."""
        self._cleared = True
        with self.transaction():
            self._run(
                "UPDATE messages SET progress = ?, state = CASE WHEN ? THEN 'delivered' ELSE state"
                " END, payload = CASE WHEN ? THEN NULL ELSE payload END"
                " WHERE conversation_id = ? AND bale_id = ? AND state = 'queued'",
                progress,
                last,
                last,
                item.conversation_id,
                item.bale_id,
            )
            self._link(item.conversation_id, item.bale_id, topic_id, telegram_id)

    def _link(self, conversation_id: int, bale_id: int, topic_id: int, telegram_id: int) -> None:
        self._run(
            "INSERT OR REPLACE INTO links VALUES (?, ?, ?, ?)",
            telegram_id,
            conversation_id,
            bale_id,
            topic_id,
        )

    def telegram_id(self, conversation_id: int, bale_id: int, topic_id: int) -> int | None:
        """The Telegram copy of a Bale message, if it is in the chat's current topic."""
        row = self._one(
            "SELECT MIN(telegram_id) AS id FROM links"
            " WHERE conversation_id = ? AND bale_id = ? AND topic_id = ?",
            conversation_id,
            bale_id,
            topic_id,
        )
        return row["id"] if row else None

    def bale_reference(self, conversation_id: int, telegram_id: int) -> tuple[int, int] | None:
        """Id and date of the Bale message behind a Telegram message of the same chat."""
        row = self._one(
            "SELECT m.bale_id, m.date FROM links l JOIN messages m"
            " ON m.conversation_id = l.conversation_id AND m.bale_id = l.bale_id"
            " WHERE l.telegram_id = ? AND l.conversation_id = ?",
            telegram_id,
            conversation_id,
        )
        return (row["bale_id"], row["date"]) if row else None

    # ---- reactions ----

    def recent(self, conversation: Conversation, limit: int) -> dict[int, int]:
        """The newest messages of a chat's current topic, as {id: date}."""
        rows = self._all(
            "SELECT bale_id, date FROM messages m WHERE conversation_id = ? AND state = 'delivered'"
            " AND date >= ? AND EXISTS (SELECT 1 FROM links l WHERE l.bale_id = m.bale_id"
            " AND l.conversation_id = m.conversation_id AND l.topic_id = ?)"
            " ORDER BY date DESC LIMIT ?",
            conversation.id,
            conversation.floor,  # what came before an Ignore stays as it was
            conversation.topic_id,
            limit,
        )
        return {row["bale_id"]: row["date"] for row in rows}

    def delivered_in(self, bale_id: int) -> tuple[int, int] | None:
        """The enabled chat that shows this Bale message, and the message's date."""
        row = self._one(
            "SELECT c.id, m.date FROM links l"
            " JOIN conversations c ON c.id = l.conversation_id AND c.topic_id = l.topic_id"
            " JOIN messages m ON m.conversation_id = c.id AND m.bale_id = l.bale_id"
            " WHERE l.bale_id = ? AND c.state = 'enabled' AND m.state = 'delivered'"
            " AND m.date >= c.floor",
            bale_id,
        )
        return (row["id"], row["date"]) if row else None

    def reactions(self, conversation_id: int, bale_id: int) -> list[Chip]:
        row = self._one(
            "SELECT found FROM reactions WHERE conversation_id = ? AND bale_id = ?",
            conversation_id,
            bale_id,
        )
        return _chips(row["found"]) if row else []

    def reactions_at(self, telegram_id: int) -> list[Chip]:
        """What the buttons on a copy show, which can be older than what Bale has."""
        row = self._one(
            "SELECT r.shown FROM links l JOIN reactions r"
            " ON r.conversation_id = l.conversation_id AND r.bale_id = l.bale_id"
            " WHERE l.telegram_id = ?",
            telegram_id,
        )
        return _chips(row["shown"]) if row else []

    def save_reactions(self, conversation_id: int, bale_id: int, chips: list[Chip]) -> None:
        self._run(
            "INSERT INTO reactions (conversation_id, bale_id, found) VALUES (?, ?, ?)"
            " ON CONFLICT DO UPDATE SET found = excluded.found",
            conversation_id,
            bale_id,
            json.dumps(chips, ensure_ascii=False),
        )

    def reactions_to_show(self, conversation: Conversation) -> list[Reacted]:
        rows = self._all(
            "SELECT r.bale_id, r.found, r.note_id, MAX(l.telegram_id) AS telegram_id,"
            " EXISTS (SELECT 1 FROM outbox o WHERE o.bale_id = r.bale_id) AS own"
            " FROM reactions r JOIN links l"
            " ON l.conversation_id = r.conversation_id AND l.bale_id = r.bale_id"
            " JOIN messages m ON m.conversation_id = r.conversation_id AND m.bale_id = r.bale_id"
            " WHERE r.conversation_id = ? AND l.topic_id = ? AND r.found != r.shown"
            " AND m.date >= ?"
            " GROUP BY r.bale_id ORDER BY telegram_id",
            conversation.id,
            conversation.topic_id,
            conversation.floor,
        )
        return [
            Reacted(
                r["bale_id"], _chips(r["found"]), r["telegram_id"], bool(r["own"]), r["note_id"]
            )
            for r in rows
        ]

    def reactions_shown(self, conversation_id: int, item: Reacted, note_id: int | None) -> None:
        self._run(
            "UPDATE reactions SET shown = ?, note_id = ? WHERE conversation_id = ? AND bale_id = ?",
            json.dumps(item.chips, ensure_ascii=False),
            note_id,
            conversation_id,
            item.bale_id,
        )

    # ---- Telegram to Bale ----

    def enqueue(
        self,
        conversation: Conversation,
        telegram_id: int,
        bale_id: int,
        text: str,
        file: dict[str, Any] | None,
        reply_to: int | None,
        show: str,
    ) -> int:
        self._run(
            "INSERT OR IGNORE INTO outbox (telegram_id, topic_id, conversation_id, epoch,"
            " peer_type, peer_id, bale_id, state, text, file, reply_to, show)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?)",
            telegram_id,
            conversation.topic_id,
            conversation.id,
            conversation.epoch,
            *conversation.peer,
            bale_id,
            text,
            json.dumps(file) if file else None,
            reply_to,
            show,
        )
        row = self._one("SELECT id FROM outbox WHERE telegram_id = ?", telegram_id)
        assert row
        return row["id"]

    def reject(self, telegram_id: int, topic_id: int | None, reason: str) -> int:
        """Remember to tell the owner that a message was not sent. Its content is not kept."""
        self._run(
            "INSERT OR IGNORE INTO outbox (telegram_id, topic_id, state, error, show)"
            " VALUES (?, ?, 'rejected', ?, 'rejected')",
            telegram_id,
            topic_id,
            reason,
        )
        row = self._one("SELECT id FROM outbox WHERE telegram_id = ?", telegram_id)
        assert row
        return row["id"]

    def outgoing(self, outbox_id: int) -> Outgoing | None:
        row = self._one("SELECT * FROM outbox WHERE id = ?", outbox_id)
        return Outgoing(**row) if row else None

    def outgoing_by_telegram(self, telegram_id: int) -> Outgoing | None:
        row = self._one("SELECT * FROM outbox WHERE telegram_id = ?", telegram_id)
        return Outgoing(**row) if row else None

    def next_outgoing(self, conversation_id: int) -> Outgoing | None:
        row = self._one(
            "SELECT * FROM outbox WHERE conversation_id = ?"
            " AND state IN ('queued', 'sending', 'uncertain') ORDER BY id LIMIT 1",
            conversation_id,
        )
        return Outgoing(**row) if row else None

    def wanted(self, item: Outgoing) -> bool:
        """The chat is synced, is still this one, and no decision came after the message."""
        conversation = self.conversation(item.conversation_id or 0)
        return (
            conversation is not None
            and conversation.state == "enabled"
            and conversation.peer == (item.peer_type, item.peer_id)
            and conversation.epoch == item.epoch
        )

    def begin_send(self, item: Outgoing) -> str:
        """Commit to one attempt: "go", "off" (no longer wanted) or "changed" (look again).

        This is the last check before a message leaves, so it reads the chat again. It also
        makes sure `item` is what the owner wants now, since a waiting message can be edited.
        """
        with self.transaction():
            if not self.wanted(item):
                return "off"
            now = now_ms()
            started = self._run(
                "UPDATE outbox SET state = 'sending', first_attempt = COALESCE(first_attempt, ?),"
                " last_attempt = ?, checks = 0 WHERE id = ? AND state = ? AND text = ? AND file IS ?",
                now,
                now,
                item.id,
                item.state,
                item.text,
                item.file,
            )
            return "go" if started else "changed"

    def save_upload(self, item: Outgoing, media: Media) -> None:
        """Remember an upload, unless the owner replaced the file while it was running."""
        self._run(
            "UPDATE outbox SET uploaded = ? WHERE id = ? AND file IS ?",
            json.dumps(asdict(media)),
            item.id,
            item.file,
        )

    def mark_sent(self, outbox_id: int, date: int, me: int) -> None:
        self._cleared = True
        with self.transaction():
            item = self.outgoing(outbox_id)
            if not item or item.state == "sent" or item.conversation_id is None:
                return
            self._run(
                "UPDATE outbox SET state = 'sent', show = 'sent', text = '', file = NULL,"
                " uploaded = NULL, error = '' WHERE id = ?",
                outbox_id,
            )
            self._run(
                "INSERT OR IGNORE INTO messages (conversation_id, bale_id, date, sender_id, state)"
                " VALUES (?, ?, ?, ?, 'delivered')",
                item.conversation_id,
                item.bale_id,
                date,
                me,
            )
            if item.bale_id is not None and item.topic_id is not None:
                self._link(item.conversation_id, item.bale_id, item.topic_id, item.telegram_id)

    def postpone(self, outbox_id: int, state: str, delay: float, show: str, *, check: bool) -> None:
        """Wait before the next step. Counts a lookup if `check`, otherwise a failed attempt."""
        self._run(
            "UPDATE outbox SET state = ?, not_before = ?, show = ?, attempts = attempts + ?,"
            " checks = checks + ?, last_attempt = CASE WHEN state = 'sending' THEN ?"
            " ELSE last_attempt END WHERE id = ? AND state IN ('queued', 'sending', 'uncertain')",
            state,
            time.time() + delay,
            show,
            not check,
            check,
            now_ms(),
            outbox_id,
        )

    def show_waiting(self, conversation_id: int) -> list[int]:
        """Bale is unreachable. Returns the messages whose status changed."""
        with self.transaction():
            rows = self._all(
                "SELECT id FROM outbox WHERE conversation_id = ? AND state = 'queued'"
                " AND show != 'waiting'",
                conversation_id,
            )
            for row in rows:
                self._run("UPDATE outbox SET show = 'waiting' WHERE id = ?", row["id"])
        return [row["id"] for row in rows]

    def fail(self, outbox_id: int, error: str) -> None:
        """Stop trying. The text stays so that the owner can press Try again."""
        with self.transaction():
            item = self.outgoing(outbox_id)
            if item and not self.wanted(item):
                self.drop(outbox_id, error)
                return
            self._run(
                "UPDATE outbox SET state = 'failed', error = ?, show = 'failed:' || attempts"
                " WHERE id = ? AND state IN ('queued', 'sending', 'uncertain')",
                error,
                outbox_id,
            )

    def drop(self, outbox_id: int, reason: str, *, unsure: bool = False) -> None:
        """Give up on a message for good and forget its content.

        `unsure` means Bale may have it after all, and the owner is told so.
        """
        self._cleared = True
        self._run(
            "UPDATE outbox SET state = 'cancelled', show = ?, error = ?, text = '', file = NULL,"
            " uploaded = NULL WHERE id = ? AND state != 'sent'",
            "unsure" if unsure else "cancelled",
            reason,
            outbox_id,
        )

    def retry(self, outbox_id: int) -> bool:
        """Queue a failed message again under the same Bale id.

        It goes back as uncertain if it was ever attempted, so history is checked first.
        """
        item = self.outgoing(outbox_id)
        if not item or not self.wanted(item):
            return False
        return bool(
            self._run(
                "UPDATE outbox SET state = CASE WHEN first_attempt IS NULL THEN 'queued'"
                " ELSE 'uncertain' END, not_before = 0, attempts = 0, checks = 0, show = 'waiting'"
                " WHERE id = ? AND state = 'failed'",
                outbox_id,
            )
        )

    def cancel(self, outbox_id: int, reason: str) -> bool:
        """Drop a message that was never attempted, or give up on a failed one."""
        item = self.outgoing(outbox_id)
        if not item or not (
            item.state == "failed" or (item.state == "queued" and item.first_attempt is None)
        ):
            return False
        self.drop(outbox_id, reason)
        return True

    def edit_queued(self, outbox_id: int, text: str, file: dict[str, Any] | None) -> bool:
        """Replace a message that has not been attempted yet."""
        self._cleared = True
        return bool(
            self._run(
                "UPDATE outbox SET text = ?, file = ?, uploaded = NULL"
                " WHERE id = ? AND state = 'queued' AND first_attempt IS NULL",
                text,
                json.dumps(file) if file else None,
                outbox_id,
            )
        )

    def note(self, outbox_id: int, note_id: int | None) -> None:
        self._run("UPDATE outbox SET note_id = ? WHERE id = ?", note_id, outbox_id)

    def renew_note(self, outbox_id: int) -> None:
        """Replace a status note with a new message, because its buttons expired."""
        self._run("UPDATE outbox SET note_id = NULL, shown = '' WHERE id = ?", outbox_id)

    def set_shown(self, outbox_id: int, shown: str) -> None:
        self._run("UPDATE outbox SET shown = ? WHERE id = ?", shown, outbox_id)

    def recover(self) -> None:
        """After a crash, a send in progress may or may not have happened."""
        self._run(
            "UPDATE outbox SET state = 'uncertain', last_attempt = ? WHERE state = 'sending'",
            now_ms(),
        )

    # ---- work lists ----

    def conversations_to_send(self) -> list[int]:
        return [
            r[0]
            for r in self._all(
                "SELECT DISTINCT conversation_id FROM outbox"
                " WHERE state IN ('queued', 'sending', 'uncertain')"
            )
        ]

    def conversations_to_deliver(self) -> list[int]:
        return [
            r[0]
            for r in self._all(
                "SELECT conversation_id FROM messages WHERE state = 'queued'"
                " UNION SELECT CAST(SUBSTR(key, 8) AS INTEGER) FROM meta WHERE key GLOB 'notice:*'"
            )
        ]

    def statuses_to_show(self) -> list[int]:
        return [r[0] for r in self._all("SELECT id FROM outbox WHERE show != shown")]

    def counts(self) -> dict[str, int]:
        found = {
            r[0]: r[1]
            for r in self._all("SELECT state, COUNT(*) FROM conversations GROUP BY state")
        }
        found["to_bale"] = self._count(
            "SELECT COUNT(*) FROM outbox WHERE state IN ('queued', 'sending', 'uncertain')"
        )
        found["failed"] = self._count("SELECT COUNT(*) FROM outbox WHERE state = 'failed'")
        found["to_telegram"] = self._count("SELECT COUNT(*) FROM messages WHERE state = 'queued'")
        return found

    # ---- names ----

    def name(self, user_id: int, max_age: float = 7 * 86400) -> str | None:
        row = self._one(
            "SELECT name FROM users WHERE id = ? AND fetched > ?", user_id, time.time() - max_age
        )
        return tidy_name(row["name"]) if row else None

    def save_names(self, names: dict[int, str]) -> None:
        for user_id, name in names.items():
            self._run("INSERT OR REPLACE INTO users VALUES (?, ?, ?)", user_id, name, time.time())


def tidy_name(name: str) -> str:
    """Names on Bale can hold extra spaces, such as one after a missing last name."""
    return " ".join(name.split())


def _chips(data: str) -> list[Chip]:
    return [Chip(*chip) for chip in json.loads(data)]


def _nonce() -> str:
    return secrets.token_hex(4)
