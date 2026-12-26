"""An in-memory Bale server that speaks the real WebSocket and protobuf framing.

All people, ids and messages are invented.
"""

from __future__ import annotations

import asyncio
import base64
import json
import time
from dataclasses import dataclass, field
from email.utils import formatdate

from aiohttp import WSMsgType, web
from pb import pb

from bale_inbox.bale.models import GROUP, USER, Peer
from bale_inbox.bale.wire import Message

ME = 1001
SARA = Peer(USER, 2001)
OMID = Peer(USER, 2002)
A_BOT = Peer(USER, 2003)
OFFICIAL = Peer(USER, 2004)
FAMILY = Peer(GROUP, 3001)
CHANNEL = Peer(GROUP, 3002)


def token() -> str:
    def part(data: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")

    payload = {
        "user_id": ME, "app_id": 4, "auth_id": "synthetic", "auth_sid": 1, "service": "test",
        "user": {"1": ME, "3": "Owner"},
    }  # fmt: skip
    return f"{part({'alg': 'none'})}.{part({'payload': payload})}.x"


def text(value: str) -> dict:
    return {15: {1: value}}


def document(file_id: int, name: str, mime: str, size: int, ext: dict | None, caption: str = ""):
    fields = {1: file_id, 2: 7, 3: size, 4: name, 5: mime}
    if ext:
        fields[7] = ext
    if caption:
        fields[8] = {1: caption}
    return {4: fields}


@dataclass
class Stored:
    id: int
    sender: int
    date: int
    content: bytes
    quote: dict | None = None


@dataclass
class FakeBale:
    clock: int = 0  # the date of the newest message
    skew: int = 5000  # how far Bale's clock is ahead of the bridge's, in ms
    past: int = 0  # date new messages this far back
    dateless: bool = False  # the server does not tell its time
    chats: dict[Peer, list[Stored]] = field(default_factory=dict)
    sockets: set = field(default_factory=set)
    sends: list[tuple[Peer, int, int]] = field(default_factory=list)  # peer, chat type, id
    requests: list[str] = field(default_factory=list)
    reads: list[tuple[Peer, int]] = field(default_factory=list)
    files: dict[int, bytes] = field(default_factory=dict)
    down: bool = False
    unauthorized: bool = False
    push: bool = True
    lose_answers: int = 0  # store the message, then drop the connection without an answer
    lose_requests: int = 0  # drop the connection before the message is stored
    refuse: tuple[int, str] | None = None
    empty_answers: int = 0  # answer without storing the message, saying neither yes nor no
    hidden: set[int] = field(default_factory=set)  # message ids that history does not show yet
    refuse_history: dict[Peer, tuple[int, str]] = field(default_factory=dict)
    gates: dict[str, asyncio.Event] = field(default_factory=dict)  # requests that must wait
    reactions: dict[int, dict[str, list[int]]] = field(default_factory=dict)  # {id: {emoji: who}}
    secret: set[int] = field(default_factory=set)  # message ids whose reactors are refused
    busy: list[str] = field(default_factory=list)  # requests to turn away once
    url: str = ""

    def __post_init__(self) -> None:
        self.names = {SARA.id: "Sara", OMID.id: "Omid", ME: "Owner"}

    # ---- what happens on Bale ----

    def tick(self) -> int:
        self.clock = max(self.clock + 1, self.now() - self.past)
        return self.clock

    def now(self) -> int:
        return int(time.time() * 1000) + self.skew

    async def write(
        self, peer: Peer, sender: int, content: dict | str, quote: Stored | None = None,
        announce: bool = True,
    ) -> Stored:  # fmt: skip
        """Someone, or the owner on another device, writes a message."""
        if isinstance(content, str):
            content = text(content)
        stored = Stored(5 * 10**15 + self.tick() % 10**12, sender, self.clock, pb(content))
        if quote:
            stored.quote = {
                1: {1: quote.id}, 3: quote.sender, 4: quote.date, 5: quote.content,
                6: {1: peer.type, 2: peer.id},
            }  # fmt: skip
        self.chats.setdefault(peer, []).append(stored)
        if announce and self.push:
            await self.announce(peer, stored)
        return stored

    async def announce(self, peer: Peer, stored: Stored) -> None:
        update = {
            1: {1: peer.type, 2: peer.id}, 2: stored.sender, 3: stored.date, 4: stored.id,
            5: stored.content,
        }  # fmt: skip
        await self.broadcast({2: {1: {1: {55: update}, 3: 1, 4: stored.date}}})

    async def announce_own(self, peer: Peer, stored: Stored) -> None:
        """The short form Bale can use for the owner's own messages: no content."""
        update = {1: {1: peer.type, 2: peer.id}, 2: stored.id, 3: stored.date}
        await self.broadcast({2: {1: {1: {4: update}, 3: 1, 4: stored.date}}})

    async def react(self, stored: Stored, emoji: str, *who: int, announce: bool = True) -> None:
        """Set who chose this emoji. Nobody means that the reaction was taken back."""
        chosen = self.reactions.setdefault(stored.id, {})
        chosen.pop(emoji, None)
        if who:
            chosen[emoji] = list(who)
        if announce and self.push:
            peer = next(p for p, messages in self.chats.items() if stored in messages)
            row = self._reaction_row(stored)
            update = {1: {1: 1, 2: peer.id}, 2: stored.id, 3: row.get(3, []), 4: stored.date}
            await self.broadcast({2: {1: {4: stored.date, 5: {9: update}}}})

    def _reaction_row(self, stored: Stored) -> dict:
        chosen = self.reactions.get(stored.id, {})
        # Bale does not reliably say who reacted here, so the names are left out.
        rows = [{2: emoji, 3: {1: len(who)}} for emoji, who in chosen.items()]
        return {1: stored.id, 2: stored.date, **({3: rows} if rows else {})}

    async def broadcast(self, frame: dict) -> None:
        for socket in list(self.sockets):
            await socket.send_bytes(pb(frame))

    async def disconnect(self) -> None:
        for socket in list(self.sockets):
            await socket.close()

    async def go_down(self) -> None:
        self.down = True
        await self.disconnect()

    def texts(self, peer: Peer) -> list[str]:
        """What the other side sees in a chat, media shown by caption."""
        found = []
        for stored in self.chats.get(peer, []):
            content = Message(stored.content)
            if body := content.sub(15):
                found.append(body.text(1))
            elif file := content.sub(4):
                caption = file.sub(8)
                found.append(f"<{file.text(4)}> {caption.text(1) if caption else ''}".strip())
        return found

    # ---- the server ----

    def app(self) -> web.Application:
        app = web.Application(client_max_size=64 * 1024 * 1024)
        app.router.add_get("/ws/", self._socket)
        app.router.add_put("/upload/{id}", self._upload)
        app.router.add_get("/file/{id}", self._file)
        return app

    async def _upload(self, request: web.Request) -> web.Response:
        self.files[int(request.match_info["id"])] = await request.read()
        return web.Response()

    async def _file(self, request: web.Request) -> web.Response:
        body = self.files.get(int(request.match_info["id"]))
        return web.Response(body=body) if body is not None else web.Response(status=404)

    async def _socket(self, request: web.Request) -> web.StreamResponse:
        if "Upgrade" not in request.headers:  # a plain request is refused, with the time
            assert not request.cookies, "the login is not needed here"
            date = "" if self.dateless else formatdate(self.now() // 1000, usegmt=True)
            return web.Response(status=400, headers={"Date": date})
        if self.unauthorized:
            return web.Response(status=401)
        if self.down:
            return web.Response(status=503)
        assert request.cookies["access_token"] == token()
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        self.sockets.add(socket)
        try:
            async for frame in socket:
                if frame.type != WSMsgType.BINARY:
                    continue
                message = Message(frame.data)
                if ping := message.sub(2):
                    await socket.send_bytes(pb({4: {1: ping.int(1)}}))
                elif call := message.sub(1):
                    answer = await self._call(call, socket)
                    if answer is None:
                        break
                    if not socket.closed:
                        await socket.send_bytes(pb({1: {**answer, 3: call.int(5)}}))
        finally:
            self.sockets.discard(socket)
            await socket.close()
        return socket

    async def _call(self, call: Message, socket) -> dict | None:
        method, body = call.text(2), call.sub(3) or Message(b"")
        self.requests.append(method)
        if gate := self.gates.get(method):
            await gate.wait()
        if method in self.busy:
            self.busy.remove(method)
            return {1: {1: 14, 2: "unavailable"}}
        return await getattr(self, f"_{method}")(body, socket)

    async def _LoadDialogs(self, body: Message, _) -> dict:
        rows = []
        for peer, messages in self.chats.items():
            if messages:
                last = messages[-1]
                rows.append((last.date, {
                    1: {1: peer.type, 2: peer.id}, 2: 1, 3: last.date, 4: last.sender,
                    5: last.id, 6: last.date, 7: last.content,
                }))  # fmt: skip
        before, limit = body.int(1), body.int(2)
        rows = sorted((r for r in rows if before < 0 or r[0] < before), key=lambda r: -r[0])
        return {2: {3: [row for _, row in rows[:limit]]}}

    async def _LoadHistory(self, body: Message, _) -> dict:
        peer = Peer(body.sub(1).int(1), body.sub(1).int(2))
        if refusal := self.refuse_history.get(peer):
            return {1: {1: refusal[0], 2: refusal[1]}}
        before, limit = body.int(2), body.int(5)
        visible = [m for m in self.chats.get(peer, []) if m.id not in self.hidden]
        found = [m for m in visible if before < 0 or m.date < before][-limit:]
        rows = []
        for m in reversed(found):
            row = {1: m.sender, 2: m.id, 3: m.date, 4: m.content}
            if m.quote:
                row[8] = m.quote
            rows.append(row)
        return {2: {1: rows}}

    async def _LoadUsers(self, body: Message, _) -> dict:
        users = []
        for peer in body.subs(1):
            user = {1: peer.int(1), 2: 1, 3: self.names.get(peer.int(1), "Someone"), 20: {1: 1}}
            if peer.int(1) == A_BOT.id:
                user |= {7: {1: 1}, 20: {1: 4}}
            if peer.int(1) == OFFICIAL.id:
                user[20] = {1: 1, 2: 1}
            users.append(user)
        return {2: {1: users}}

    async def _GetFullGroup(self, body: Message, _) -> dict:
        group = body.sub(1).int(1)
        if group == CHANNEL.id:
            return {2: {1: {1: group, 3: "News", 7: 1, 10: 9, 18: {1: 3}}}}
        return {2: {1: {1: group, 3: "Family", 7: 0, 10: 5, 18: {1: 2}}}}

    async def _GetMessagesReactions(self, body: Message, _) -> dict:
        peer = Peer(body.sub(1).int(1), body.sub(1).int(2))
        asked = {(ref.int(2), ref.int(1)) for ref in body.subs(2)}
        found = [m for m in self.chats.get(peer, []) if (m.id, m.date) in asked]
        return {2: {1: [self._reaction_row(m) for m in found]}}

    async def _GetMessageReactionsList(self, body: Message, _) -> dict:
        if body.int(2) in self.secret:
            return {1: {1: 5, 2: "not found"}}
        who = self.reactions.get(body.int(2), {}).get(body.text(4), [])
        return {2: {1: [{1: user, 2: body.text(4), 3: 1} for user in who]}}

    async def _SendMessage(self, body: Message, socket) -> dict | None:
        if self.lose_requests:
            self.lose_requests -= 1
            return None
        if self.empty_answers:
            self.empty_answers -= 1
            return {}
        if self.refuse:
            return {1: {1: self.refuse[0], 2: self.refuse[1]}}
        peer = Peer(body.sub(1).int(1), body.sub(1).int(2))
        self.sends.append((peer, body.sub(6).int(1), body.int(2)))
        stored = Stored(body.int(2), ME, self.tick(), body.bytes(3))
        if quoted := body.sub(5):
            stored.quote = {
                1: {1: quoted.int(2)}, 3: 0, 4: quoted.sub(3).int(1), 5: text(""), 6: {1: 1, 2: 1},
            }  # fmt: skip
        self.chats.setdefault(peer, []).append(stored)
        if self.push:
            await self.announce(peer, stored)  # Bale reports the send before it answers
        if self.lose_answers:
            self.lose_answers -= 1
            return None
        # One extension, not a list. aiobale's own response model rejects this shape.
        extension = {1: "previous_message_rid", 2: {4: 1}}
        return {2: {1: 1, 2: stored.date, 4: extension}}

    async def _MessageRead(self, body: Message, _) -> dict:
        self.reads.append((Peer(body.sub(1).int(1), body.sub(1).int(2)), body.int(2)))
        return {2: {1: 1}}

    async def _GetNasimFileUploadUrl(self, body: Message, _) -> dict:
        file_id = 900 + len(self.files)
        return {2: {1: file_id, 2: f"{self.url}/upload/{file_id}", 4: 65536}}

    async def _GetNasimFileUrl(self, body: Message, _) -> dict:
        file_id = body.sub(1).int(1)
        url = f"{self.url}/file/{file_id}"
        return {2: {1: {1: file_id, 2: url, 3: 60000, 7: {1: 65536}}}}
