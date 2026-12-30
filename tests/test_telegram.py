"""The Bot API client on refusals, floods and broken downloads."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from bale_inbox import telegram as api
from bale_inbox.telegram import Pacer, Telegram, TelegramError, TelegramUnavailable

TOKEN = "123456789:" + "A" * 35  # synthetic


class Server:
    """Answers each method with a prepared refusal, and serves one file."""

    def __init__(self) -> None:
        self.refusals: dict[str, dict] = {}
        self.calls: list[str] = []
        self.body = b"0123456789"
        self.cut = False

    async def method(self, request: web.Request) -> web.Response:
        method = request.match_info["method"]
        self.calls.append(method)
        if refusal := self.refusals.get(method):
            return web.json_response({"ok": False, "description": "no", **refusal})
        result = [] if method == "getForumTopicIconStickers" else {"file_path": "a"}
        return web.json_response({"ok": True, "result": result})

    async def file(self, request: web.Request) -> web.StreamResponse:
        length = len(self.body) + (5 if self.cut else 0)  # promise more than there is
        response = web.StreamResponse(headers={"Content-Length": str(length)})
        await response.prepare(request)
        await response.write(self.body)
        if self.cut and request.transport:
            request.transport.close()
        return response


@pytest.fixture
def server() -> Server:
    return Server()


@pytest.fixture
async def telegram(server: Server) -> AsyncIterator[Telegram]:
    app = web.Application()
    app.router.add_post(f"/bot{TOKEN}/{{method}}", server.method)
    app.router.add_get(f"/file/bot{TOKEN}/a", server.file)
    async with TestServer(app) as running:
        telegram = Telegram(TOKEN, 777, base=str(running.make_url("")), pacer=Pacer(1e6, 1000))
        yield telegram
        await telegram.close()


async def test_closing_an_unused_client_is_fine() -> None:
    telegram = Telegram(TOKEN, 777)
    await telegram.close()
    assert telegram._http is None


async def test_a_flood_that_does_not_end_is_given_up(server: Server, telegram: Telegram) -> None:
    flood = {"error_code": 429, "parameters": {"retry_after": 0}}
    server.refusals["sendMessage"] = flood
    with pytest.raises(TelegramUnavailable, match="flood limit"):
        await telegram.send_text("hi")
    assert server.calls == ["sendMessage"] * 5


async def test_a_blocked_bot_is_noticed_only_when_it_matters(
    server: Server, telegram: Telegram
) -> None:
    server.refusals["deleteMessage"] = {"error_code": 403}
    await telegram.delete(5)
    with pytest.raises(TelegramError) as caught:
        await telegram.delete(5, lambda: True)
    assert caught.value.code == 403


async def test_a_blocked_bot_does_not_try_a_topic_twice(server: Server, telegram: Telegram) -> None:
    telegram._icons = {"💬": "5"}
    server.refusals["createForumTopic"] = {"error_code": 403}
    with pytest.raises(TelegramError) as caught:
        await telegram.create_topic("Sara", "💬")
    assert caught.value.code == 403 and server.calls == ["createForumTopic"]


async def test_a_download_stops_at_the_limit(
    server: Server, telegram: Telegram, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    await telegram.download("a", tmp_path / "a")
    assert (tmp_path / "a").read_bytes() == server.body
    monkeypatch.setattr(api, "DOWNLOAD_LIMIT", 9)
    with pytest.raises(TelegramError, match="too big"):
        await telegram.download("a", tmp_path / "b")
    assert (tmp_path / "b").read_bytes() == b""


async def test_a_download_that_breaks_off_can_be_tried_again(
    server: Server, telegram: Telegram, tmp_path: Path
) -> None:
    server.cut = True
    with pytest.raises(TelegramUnavailable) as caught:
        await telegram.download("a", tmp_path / "a")
    assert "AAAA" not in str(caught.value)
