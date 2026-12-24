"""Durable state. Every decision, queue and id mapping survives a restart.

Two rules hold throughout:

* Message text is stored only for enabled chats, and only until it is delivered.
* An outbox row carries its own destination, copied from the topic's chat when the owner
  pressed Send, and is checked against that chat again before it is sent.
"""

from __future__ import annotations

import json
import os
import secrets
import sqlite3
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from .bale.models import BaleMessage, Content, Media, Peer, PeerInfo, Quote

SCHEMA_VERSION = 1

SCHEMA = """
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
    attempts INTEGER NOT NULL DEFAULT 0,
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
"""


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

    def message(self) -> BaleMessage:
        data = json.loads(self.payload or "{}")
        quote = data.get("quote")
        return BaleMessage(
            self.bale_id,
            self.sender_id,
            self.date,
            _content(data["content"]),
            Quote(quote["message_id"], quote["sender_id"], _content(quote["content"]))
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
    peer_type: int | None
    peer_id: int | None
    bale_id: int | None
    state: str
    text: str
    file: str | None
    uploaded: str | None
    reply_to: int | None
    first_attempt: int | None
    attempts: int
    not_before: float
    error: str
    note_id: int | None
    show: str
    shown: str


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
    def transaction(self) -> Iterator[None]:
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
                "INSERT OR IGNORE INTO conversations (peer_type, peer_id, state, since, nonce)"
                " VALUES (?, ?, 'quiet', ?, ?)",
                *peer,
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
                    "UPDATE conversations SET since = MAX(since, ?)"
                    " WHERE peer_type = ? AND peer_id = ? AND state = 'quiet'",
                    since,
                    *peer,
                )
        conversation = self.by_peer(peer)
        assert conversation
        return conversation

    def classify(self, conversation_id: int, info: PeerInfo) -> None:
        self._run(
            "UPDATE conversations SET state = ?, title = ?, chat_type = ?"
            " WHERE id = ? AND state = 'new'",
            "excluded" if info.excluded else "pending",
            "" if info.excluded else info.title,
            info.chat_type,
            conversation_id,
        )

    def set_topic(self, conversation_id: int, topic_id: int) -> None:
        self._run("UPDATE conversations SET topic_id = ? WHERE id = ?", topic_id, conversation_id)

    def forget_topic(self, conversation_id: int, topic_id: int) -> None:
        """The topic was deleted in Telegram. Its id is dropped and never maps again."""
        self._run(
            "UPDATE conversations SET topic_id = NULL, panel_id = NULL, panel_shown = 0"
            " WHERE id = ? AND topic_id = ?",
            conversation_id,
            topic_id,
        )

    def set_panel(self, conversation_id: int, topic_id: int, panel_id: int, shown: int) -> None:
        self._run(
            "UPDATE conversations SET panel_id = ?, panel_shown = ? WHERE id = ? AND topic_id = ?",
            panel_id,
            shown,
            conversation_id,
            topic_id,
        )

    def renew_panel(self, conversation_id: int) -> None:
        """Replace the panel with a new message and kill the buttons on the old one."""
        self._run(
            "UPDATE conversations SET panel_id = NULL, panel_shown = 0, nonce = ? WHERE id = ?",
            _nonce(),
            conversation_id,
        )

    def enable(self, conversation_id: int) -> bool:
        """Opt in. The first yes catches up on waiting messages; a yes after Ignore does not."""
        with self.transaction():
            conversation = self.conversation(conversation_id)
            if not conversation or conversation.state not in ("pending", "ignored"):
                return False
            if conversation.state == "ignored":
                # Bale's clock may be ahead of this one, so also start after everything that
                # was announced while the chat was ignored.
                start = max(now_ms(), conversation.heard + 1)
                self._run(
                    "UPDATE conversations SET since = ?, trim_own = 0 WHERE id = ?",
                    start,
                    conversation_id,
                )
            self._run(
                "UPDATE conversations SET state = 'enabled', nonce = ?, dirty = dirty + 1,"
                " panel_rev = panel_rev + 1 WHERE id = ?",
                _nonce(),
                conversation_id,
            )
            return True

    def ignore(self, conversation_id: int) -> bool:
        """Opt out. Anything not delivered yet, in either direction, is dropped."""
        self._cleared = True
        with self.transaction():
            changed = self._run(
                "UPDATE conversations SET state = 'ignored', nonce = ?, dirty = 0,"
                " read_wanted = 0, panel_rev = panel_rev + 1"
                " WHERE id = ? AND state IN ('pending', 'enabled')",
                _nonce(),
                conversation_id,
            )
            if not changed:
                return False
            self._run(
                "UPDATE messages SET state = 'skipped', payload = NULL"
                " WHERE conversation_id = ? AND state = 'queued'",
                conversation_id,
            )
            for row in self._all(
                "SELECT id FROM outbox WHERE conversation_id = ? AND state = 'queued'",
                conversation_id,
            ):
                self.cancel(row["id"], "Syncing was turned off for this chat.")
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
        """Ask to mark the chat read, up to the newest message the owner can see here."""
        row = self._one(
            "SELECT MAX(date) AS date FROM messages WHERE conversation_id = ? AND state = 'delivered'",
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

    def ingest(self, seen: Conversation, messages: Iterable[BaleMessage], me: int) -> int:
        """Queue unseen messages and move the read position. Returns how many were queued.

        `seen` is the row the history request was based on. If the owner changed the
        decision while history was loading, nothing is stored.
        """
        queued = 0
        with self.transaction():
            current = self.conversation(seen.id)
            if not current or current.state != "enabled" or current.nonce != seen.nonce:
                return 0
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
                payload = (
                    None
                    if skip
                    else json.dumps(
                        {
                            "content": asdict(message.content),
                            "quote": asdict(message.quote) if message.quote else None,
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
                "UPDATE conversations SET since = ?, trim_own = 0,"
                " dirty = CASE WHEN dirty = ? THEN 0 ELSE dirty END WHERE id = ?",
                newest,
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

    def count_attempt(self, item: Queued) -> int:
        self._run(
            "UPDATE messages SET attempts = attempts + 1 WHERE conversation_id = ? AND bale_id = ?",
            item.conversation_id,
            item.bale_id,
        )
        return item.attempts + 1

    def mark_delivered(self, item: Queued, topic_id: int, telegram_ids: list[int]) -> None:
        self._cleared = True
        with self.transaction():
            self._run(
                "UPDATE messages SET state = 'delivered', payload = NULL"
                " WHERE conversation_id = ? AND bale_id = ?",
                item.conversation_id,
                item.bale_id,
            )
            self._link(item.conversation_id, item.bale_id, topic_id, telegram_ids)

    def _link(self, conversation_id: int, bale_id: int, topic_id: int, ids: list[int]) -> None:
        for telegram_id in ids:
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
            "INSERT OR IGNORE INTO outbox (telegram_id, topic_id, conversation_id, peer_type,"
            " peer_id, bale_id, state, text, file, reply_to, show)"
            " VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?)",
            telegram_id,
            conversation.topic_id,
            conversation.id,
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

    def begin_send(self, item: Outgoing) -> str:
        """Commit to one attempt: "go", "off" (chat no longer valid) or "changed" (look again).

        This is the last check before a message leaves, so it reads the chat again. It also
        makes sure `item` is what the owner wants now, since a waiting message can be edited.
        """
        with self.transaction():
            conversation = self.conversation(item.conversation_id or 0)
            if (
                not conversation
                or conversation.state != "enabled"
                or conversation.peer != (item.peer_type, item.peer_id)
            ):
                return "off"
            started = self._run(
                "UPDATE outbox SET state = 'sending', first_attempt = COALESCE(first_attempt, ?)"
                " WHERE id = ? AND state = ? AND text = ? AND file IS ?",
                now_ms(),
                item.id,
                item.state,
                item.text,
                item.file,
            )
            return "go" if started else "changed"

    def save_upload(self, outbox_id: int, media: Media) -> None:
        self._run(
            "UPDATE outbox SET uploaded = ? WHERE id = ?", json.dumps(asdict(media)), outbox_id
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
                self._link(item.conversation_id, item.bale_id, item.topic_id, [item.telegram_id])

    def postpone(self, outbox_id: int, state: str, delay: float, show: str) -> None:
        """Count a try that did not work out and wait before the next one."""
        self._run(
            "UPDATE outbox SET state = ?, not_before = ?, show = ?, attempts = attempts + 1"
            " WHERE id = ? AND state IN ('queued', 'sending', 'uncertain')",
            state,
            time.time() + delay,
            show,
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
        self._run(
            "UPDATE outbox SET state = 'failed', error = ?, show = 'failed:' || attempts"
            " WHERE id = ? AND state IN ('queued', 'sending', 'uncertain')",
            error,
            outbox_id,
        )

    def retry(self, outbox_id: int) -> bool:
        """Queue a failed message again under the same Bale id.

        It goes back as uncertain if it was ever attempted, so history is checked first.
        """
        return bool(
            self._run(
                "UPDATE outbox SET state = CASE WHEN first_attempt IS NULL THEN 'queued'"
                " ELSE 'uncertain' END, not_before = 0, attempts = 0, show = 'waiting'"
                " WHERE id = ? AND state = 'failed'",
                outbox_id,
            )
        )

    def cancel(self, outbox_id: int, reason: str) -> bool:
        """Drop a message that was never attempted, or give up on a failed one."""
        self._cleared = True
        return bool(
            self._run(
                "UPDATE outbox SET state = 'cancelled', show = 'cancelled', error = ?, text = '',"
                " file = NULL, uploaded = NULL WHERE id = ?"
                " AND (state = 'failed' OR (state = 'queued' AND first_attempt IS NULL))",
                reason,
                outbox_id,
            )
        )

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

    def set_shown(self, outbox_id: int, shown: str) -> None:
        self._run("UPDATE outbox SET shown = ? WHERE id = ?", shown, outbox_id)

    def recover(self) -> None:
        """After a crash, a send in progress may or may not have happened."""
        self._run("UPDATE outbox SET state = 'uncertain' WHERE state = 'sending'")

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
                "SELECT DISTINCT conversation_id FROM messages WHERE state = 'queued'"
            )
        ]

    def statuses_to_show(self) -> list[int]:
        return [r[0] for r in self._all("SELECT id FROM outbox WHERE show != shown")]

    def counts(self) -> dict[str, int]:
        found = {
            r[0]: r[1]
            for r in self._all("SELECT state, COUNT(*) FROM conversations GROUP BY state")
        }
        found["to_bale"] = self._one(
            "SELECT COUNT(*) FROM outbox WHERE state IN ('queued', 'sending', 'uncertain')"
        )[0]
        found["failed"] = self._one("SELECT COUNT(*) FROM outbox WHERE state = 'failed'")[0]
        found["to_telegram"] = self._one("SELECT COUNT(*) FROM messages WHERE state = 'queued'")[0]
        return found

    # ---- names ----

    def name(self, user_id: int, max_age: float = 7 * 86400) -> str | None:
        row = self._one(
            "SELECT name FROM users WHERE id = ? AND fetched > ?", user_id, time.time() - max_age
        )
        return row["name"] if row else None

    def save_names(self, names: dict[int, str]) -> None:
        for user_id, name in names.items():
            self._run("INSERT OR REPLACE INTO users VALUES (?, ?, ?)", user_id, name, time.time())


def _nonce() -> str:
    return secrets.token_hex(4)
