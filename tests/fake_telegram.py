"""An in-memory Bot API server for one private chat with topics."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field

from aiohttp import web

OWNER = 777
TOKEN = "123456789:" + "A" * 35  # synthetic


@dataclass
class Shown:
    """One message as the owner sees it."""

    id: int
    topic: int | None
    text: str
    kind: str = "text"
    file: bytes = b""
    file_name: str = ""
    reply_to: int | None = None
    buttons: list = field(default_factory=list)
    entities: list = field(default_factory=list)
    silent: bool = False


@dataclass
class FakeTelegram:
    topics: dict[int, str] = field(default_factory=dict)
    icons: dict[str, str] = field(default_factory=dict)  # topic name to icon
    stock_icons: tuple[str, ...] | None = ("💬", "🗣")  # None: Telegram refuses the list
    icons_down: bool = False  # only the list of icons fails
    refuse_icon: bool = False
    shown: dict[int, Shown] = field(default_factory=dict)
    reactions: dict[int, str | None] = field(default_factory=dict)
    answers: list[str] = field(default_factory=list)
    updates: list[dict] = field(default_factory=list)
    files: dict[str, bytes] = field(default_factory=dict)
    topics_enabled: bool = True
    down: bool = False
    settings: dict = field(default_factory=dict)
    flood: int = 0
    flood_changes: int = 0  # the same for edits and deletions
    poll_delay: float = 0
    fail_after: int | None = None  # accept this many messages, then fail one
    unfiled: int = 0  # put this many messages outside any topic and leave the topic out
    misfile: int = 0  # accept this many messages for a missing topic, but file them elsewhere
    refuse_kinds: set[str] = field(default_factory=set)
    refuse_delete: bool = False  # Telegram keeps a topic it was told to delete
    gates: list[tuple[str, asyncio.Event]] = field(default_factory=list)  # calls that must wait
    proxy_error: int | None = None  # a server in between refuses one upload with an HTML page
    calls: list[str] = field(default_factory=list)
    missed: list[str] = field(default_factory=list)  # calls while the server was down
    next_id: int = 100
    next_update: int = 5000

    def __post_init__(self) -> None:
        self._news = asyncio.Event()

    # ---- what the owner does ----

    def _id(self) -> int:
        self.next_id += 1
        return self.next_id

    def message(self, topic: int | None, sender: int = OWNER, chat: int = OWNER, **content) -> dict:
        message = {
            "message_id": self._id(),
            "from": {"id": sender, "is_bot": False},
            "chat": {"id": chat, "type": "private"},
            "date": 1,
            **content,
        }
        if topic is not None:
            message |= {"message_thread_id": topic, "is_topic_message": True}
        return message

    def feed(self, **update) -> None:
        self.next_update += 1
        self.updates.append({"update_id": self.next_update, **update})
        self._news.set()

    def send(self, topic: int | None, text: str, reply_to: int | None = None, **more) -> int:
        """The owner presses Send."""
        message = self.message(topic, text=text, **more)
        if reply_to:
            message["reply_to_message"] = {"message_id": reply_to}
        self.feed(message=message)
        return message["message_id"]

    def press(self, shown: Shown, label: str, sender: int = OWNER, **override) -> None:
        data = next(b["callback_data"] for row in shown.buttons for b in row if label in b["text"])
        self.press_data(shown.id, shown.topic, data, sender, **override)

    def press_data(
        self, message_id: int, topic: int | None, data: str, sender: int = OWNER, **override
    ) -> None:
        message = {
            "message_id": message_id,
            "from": {"id": 123456789, "is_bot": True},
            "chat": {"id": OWNER, "type": "private"},
            "date": 1,
        }
        if topic is not None:
            message |= {"message_thread_id": topic, "is_topic_message": True}
        query = {"id": "q", "from": {"id": sender, "is_bot": False}, "data": data}
        self.feed(callback_query={**query, "message": message | override})

    def delete_topic(self, topic: int) -> None:
        del self.topics[topic]
        self.shown = {i: m for i, m in self.shown.items() if m.topic != topic}

    # ---- what the owner sees ----

    def topic(self, name: str) -> int:
        found = [topic for topic, title in self.topics.items() if title == name]
        assert len(found) == 1, f"{name}: {self.topics}"
        return found[0]

    def panel(self, name: str) -> Shown:
        """The message with the chat's buttons."""
        topic = self.topic(name)
        return next(
            m for m in self.shown.values()
            if m.topic == topic and any(b["callback_data"][0] == "c" for r in m.buttons for b in r)
        )  # fmt: skip

    def chat(self, name: str) -> list[str]:
        """The copied messages in a topic: no panel and no status notes."""
        topic = self.topic(name)
        return [
            m.text if m.kind == "text" else f"<{m.kind}> {m.text}".strip()
            for m in self.shown.values()
            if m.topic == topic
            and not any(b["callback_data"][0] != "r" for row in m.buttons for b in row)
            and not m.text.startswith(("⏳", "❌", "⚠️", "Synced.", "Ignored.", "New message"))
        ]

    def notes(self) -> list[Shown]:
        return [m for m in self.shown.values() if m.text.startswith(("⏳", "❌", "⚠️"))]

    def chips(self, text: str) -> list[str]:
        """The reactions shown under the copy with this text."""
        shown = next(m for m in self.shown.values() if text in m.text)
        return [b["text"] for row in shown.buttons for b in row if b["callback_data"][0] == "r"]

    def everything(self) -> str:
        """All text and file bytes Telegram has ever been given, for leak checks."""
        return self.log

    log: str = ""

    # ---- the server ----

    def app(self) -> web.Application:
        app = web.Application(client_max_size=64 * 1024 * 1024)
        app.router.add_post(f"/bot{TOKEN}/{{method}}", self._method)
        app.router.add_get(f"/file/bot{TOKEN}/{{path}}", self._file)
        return app

    async def _file(self, request: web.Request) -> web.Response:
        return web.Response(body=self.files[request.match_info["path"]])

    async def _method(self, request: web.Request) -> web.Response:
        method = request.match_info["method"]
        file, file_name = b"", ""
        if request.content_type == "application/json":
            params = await request.json()
        else:
            params = {}
            for key, value in (await request.post()).items():
                if isinstance(value, web.FileField):
                    file, file_name = value.file.read(), value.filename
                else:
                    try:
                        params[key] = json.loads(value)
                    except ValueError:
                        params[key] = value
        if self.down:
            self.missed.append(method)
            return web.json_response({"ok": False, "error_code": 502, "description": "Bad Gateway"})
        if gate := next((gate for gate in self.gates if gate[0] == method), None):
            self.gates.remove(gate)
            await gate[1].wait()
        self.calls.append(method)
        if method != "getUpdates":
            self.log += json.dumps(params, ensure_ascii=False) + file.decode("latin-1")
        if self.proxy_error and file:
            status, self.proxy_error = self.proxy_error, None
            return web.Response(status=status, text="<html>refused</html>")
        if self.icons_down and method == "getForumTopicIconStickers":
            error = {"ok": False, "error_code": 500, "description": "Internal Server Error"}
            return web.json_response(error)
        if self.flood_changes and method in ("editMessageText", "deleteMessage"):
            self.flood_changes -= 1
            error = {"ok": False, "error_code": 429, "description": "Too Many Requests"}
            return web.json_response({**error, "parameters": {"retry_after": 0.5}})
        if self.flood and method.startswith("send"):
            self.flood -= 1
            error = {"ok": False, "error_code": 429, "description": "Too Many Requests"}
            return web.json_response({**error, "parameters": {"retry_after": 0.05}})
        if self.fail_after is not None and method.startswith("send"):
            self.fail_after -= 1
            if self.fail_after < 0:
                self.fail_after = None
                error = {"ok": False, "error_code": 503, "description": "Service Unavailable"}
                return web.json_response(error)
        try:
            result = await self._run(method, params, file, file_name)
        except ValueError as error:
            answer = {"ok": False, "error_code": 400, "description": f"Bad Request: {error}"}
            return web.json_response(answer)
        return web.json_response({"ok": True, "result": result})

    async def _run(self, method: str, params: dict, file: bytes, file_name: str):
        if method != "getMe" and method != "getUpdates" and "chat_id" in params:
            assert params["chat_id"] == OWNER, "the bot wrote to someone else"
        match method:
            case "getUpdates":
                return await self._get_updates(params)
            case "getMe":
                return {"id": 123456789, "is_bot": True, "has_topics_enabled": self.topics_enabled}
            case "getForumTopicIconStickers":
                if self.stock_icons is None:
                    raise ValueError("no icons")
                known = [{"emoji": e, "custom_emoji_id": f"id {e}"} for e in self.stock_icons]
                return [{"file_id": "a sticker without an emoji"}, *known]
            case "createForumTopic":
                if self.refuse_icon and "icon_custom_emoji_id" in params:
                    raise ValueError("STICKER_INVALID")
                topic = self._id()
                if icon := params.get("icon_custom_emoji_id"):
                    self.icons[params["name"]] = icon.removeprefix("id ")
                self.topics[topic] = params["name"]
                return {"message_thread_id": topic, "name": params["name"]}
            case "deleteForumTopic":
                if self.refuse_delete:
                    raise ValueError("not enough rights")
                if params["message_thread_id"] not in self.topics:
                    raise ValueError("TOPIC_ID_INVALID")
                self.delete_topic(params["message_thread_id"])
                return True
            case "getFile":
                return {"file_path": params["file_id"]}
            case "setMessageReaction":
                reaction = params["reaction"]
                self.reactions[params["message_id"]] = reaction[0]["emoji"] if reaction else None
                return True
            case "setMySettings":
                self.settings = params
                self.topics_enabled = params["has_topics_enabled"]
                return True
            case "setMyCommands" | "sendChatAction":
                return True
            case "answerCallbackQuery":
                self.answers.append(params["text"])
                return True
            case "deleteMessage":
                self.shown.pop(params["message_id"], None)
                return True
            case "editMessageReplyMarkup":
                shown = self.shown.get(params["message_id"])
                if not shown:
                    raise ValueError("message to edit not found")
                shown.buttons = params["reply_markup"]["inline_keyboard"]
                return {"message_id": shown.id}
            case "editMessageText":
                shown = self.shown.get(params["message_id"])
                if not shown:
                    raise ValueError("message to edit not found")
                shown.text = params["text"]
                shown.buttons = params["reply_markup"]["inline_keyboard"]
                return {"message_id": shown.id}
        assert method.startswith("send"), method
        topic = params.get("message_thread_id")
        if self.unfiled and topic is not None:
            self.unfiled -= 1
            topic = None
        elif self.misfile and topic is not None:
            self.misfile -= 1
            topic = 1
        elif topic is not None and topic not in self.topics:
            raise ValueError("message thread not found")
        kind = method.removeprefix("send").lower().replace("message", "text")
        if kind in self.refuse_kinds:
            raise ValueError("PHOTO_INVALID_DIMENSIONS")
        assert kind != "sticker" or not params.get("caption"), "Telegram drops a sticker's caption"
        body = params.get("text") if kind == "text" else params.get("caption", "")
        if kind == "text":
            if not body or not body.strip():
                raise ValueError("message text is empty")
            assert len(body.encode("utf-16-le")) // 2 <= 4096
        else:
            assert len(body.encode("utf-16-le")) // 2 <= 1024
        shown = Shown(
            self._id(), topic, body, kind, file, file_name,
            (params.get("reply_parameters") or {}).get("message_id"),
            (params.get("reply_markup") or {}).get("inline_keyboard", []),
            params.get("entities") or params.get("caption_entities") or [],
            bool(params.get("disable_notification")),
        )  # fmt: skip
        self.shown[shown.id] = shown
        return {"message_id": shown.id, **({"message_thread_id": topic} if topic else {})}

    async def _get_updates(self, params: dict) -> list[dict]:
        await asyncio.sleep(self.poll_delay)
        offset = params.get("offset") or 0
        self.updates = [u for u in self.updates if u["update_id"] >= offset]
        if not self.updates and params.get("timeout"):
            self._news.clear()
            try:
                async with asyncio.timeout(0.5):
                    await self._news.wait()
            except TimeoutError:
                return []
        return list(self.updates)
