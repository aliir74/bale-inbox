"""The commands themselves, against the fake servers."""

from __future__ import annotations

import asyncio
import signal
from functools import partial

import pytest
from conftest import eventually
from fake_bale import ME, SARA, token
from fake_telegram import OWNER, TOKEN

from bale_inbox import cli
from bale_inbox.bale.client import BaleUser
from bale_inbox.config import Config, ConfigError
from bale_inbox.store import Store
from bale_inbox.telegram import Pacer, Telegram


@pytest.fixture
def config(world, monkeypatch) -> Config:
    base = str(world._telegram_server.make_url(""))
    monkeypatch.setattr(cli, "Telegram", partial(Telegram, base=base, pacer=Pacer(1e6, 1000)))
    ws_url = world.bale.url.replace("http", "ws") + "/ws/"
    monkeypatch.setattr(cli, "BaleUser", lambda _: BaleUser(token=token(), ws_url=ws_url))
    config = Config(home=world.dir, bot_token=TOKEN, owner=OWNER)
    config.session_file.write_bytes(b"synthetic")
    return config


async def test_run_works_until_it_is_told_to_stop(world, config):
    running = asyncio.create_task(cli._run(config))
    await eventually(lambda: world.bale.sockets and "LoadDialogs" in world.bale.requests)
    world.bale.clock = int(asyncio.get_running_loop().time()) + 10**13
    await world.bale.write(SARA, SARA.id, "hello")
    await eventually(lambda: world.telegram.panel("Sara"))
    world.telegram.press(world.telegram.panel("Sara"), "Sync")
    await eventually(lambda: world.telegram.chat("Sara") == ["hello"])
    signal.raise_signal(signal.SIGTERM)
    await asyncio.wait_for(running, 5)
    assert config.session_file.stat().st_mode & 0o077 == 0


async def test_run_refuses_a_database_of_other_accounts(config):
    store = Store(config.database)
    store.bind(f"123456789:{OWNER}:{ME + 1}")
    store.close()
    with pytest.raises(ConfigError, match="another bot, owner or Bale account"):
        await cli._run(config)


async def test_run_needs_topics_and_a_login(world, config):
    world.telegram.topics_enabled = False
    with pytest.raises(ConfigError, match="setup-bot"):
        await cli._run(config)
    world.telegram.topics_enabled = True
    config.session_file.unlink()
    with pytest.raises(ConfigError, match="bale-inbox login"):
        await cli._run(config)


async def test_setup_and_check(world, config, capsys):
    world.telegram.topics_enabled = False
    await cli._setup_bot(config)
    assert world.telegram.settings["can_join_groups"] is False
    await cli._check(config)
    out = capsys.readouterr().out
    assert "The bot is ready" in out and "the bot can write to you" in out
    assert world.bale.requests == [], "check must not touch the Bale account"


def test_only_one_bridge_runs(tmp_path):
    held = cli._lock(tmp_path)
    assert held
    with pytest.raises(ConfigError, match="already running"):
        cli._lock(tmp_path)


async def test_login_never_overwrites_a_session(tmp_path):
    (tmp_path / "session.bale").write_bytes(b"synthetic")
    with pytest.raises(ConfigError, match="exists already"):
        await cli._login(tmp_path)


def test_command_line_reports_problems_in_one_line(tmp_path, monkeypatch):
    monkeypatch.setenv("BALE_INBOX_HOME", str(tmp_path / "new"))
    monkeypatch.setattr("sys.argv", ["bale-inbox", "run"])
    with pytest.raises(SystemExit, match="Copy config.example.env there"):
        cli.main()
    assert (tmp_path / "new").stat().st_mode & 0o077 == 0
