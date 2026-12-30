"""The commands themselves, against the fake servers."""

from __future__ import annotations

import asyncio
import logging
import os
import runpy
import signal
import sys
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiobale.enums import AuthErrors
from conftest import eventually
from fake_bale import ME, SARA, token
from fake_telegram import OWNER, TOKEN

from bale_inbox import cli
from bale_inbox.bale.client import BaleUser
from bale_inbox.config import Config, ConfigError
from bale_inbox.store import Store
from bale_inbox.telegram import Pacer, Telegram, TelegramError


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


async def test_run_says_that_the_bot_token_was_revoked(config, monkeypatch):
    async def revoked(*_):
        raise TelegramError(401, "Unauthorized")

    monkeypatch.setattr(Telegram, "updates", revoked)
    with pytest.raises(ConfigError, match="refused the bot token"):
        await cli._run(config)


async def test_run_does_not_hide_an_unknown_failure(config, monkeypatch):
    async def broken(_):
        raise ExceptionGroup("tasks", [RuntimeError("unexpected")])

    monkeypatch.setattr(cli.Bridge, "run", broken)
    with pytest.raises(ExceptionGroup, match="tasks"):
        await cli._run(config)


# ---- login ----


@pytest.fixture
def account(tmp_path, monkeypatch):
    """An invented Bale account that accepts one code and one password."""
    from secrets import token_hex

    challenge = token_hex(12)
    account = SimpleNamespace(
        challenge=challenge,
        start_phone_auth=AsyncMock(return_value=SimpleNamespace(transaction_hash="hash")),
        validate_password=AsyncMock(return_value=object()),
        session=SimpleNamespace(close=AsyncMock()),
        typed=iter([" 12345 ", challenge]),
    )

    async def validate_code(code: str, transaction_hash: str) -> object:
        assert (code, transaction_hash) == ("12345", "hash")
        (tmp_path / "session.bale").write_bytes(b"synthetic")
        (tmp_path / "session.bale").chmod(0o644)
        return object()

    account.validate_code = AsyncMock(side_effect=validate_code)
    monkeypatch.setattr(cli, "Client", lambda session_file: account)
    monkeypatch.setattr("builtins.input", lambda _: "09120000000")
    monkeypatch.setattr(cli.getpass, "getpass", lambda _: next(account.typed))
    return account


async def test_login_keeps_the_session_private(account, tmp_path, capsys):
    await cli._login(tmp_path)
    account.start_phone_auth.assert_awaited_once_with(989120000000)
    account.validate_password.assert_not_called()
    account.session.close.assert_awaited_once()
    assert (tmp_path / "session.bale").stat().st_mode & 0o777 == 0o600
    out = capsys.readouterr().out
    assert "Logged in to Bale" in out and "12345" not in out


async def test_login_asks_for_the_password_only_if_bale_does(account, tmp_path):
    account.validate_code.side_effect = [AuthErrors.PASSWORD_NEEDED]

    async def validate_password(*_) -> object:
        (tmp_path / "session.bale").write_bytes(b"synthetic")
        return object()

    account.validate_password.side_effect = validate_password
    await cli._login(tmp_path)
    account.validate_password.assert_awaited_once_with(account.challenge, "hash")


async def test_login_needs_a_phone_number(account, tmp_path, monkeypatch):
    monkeypatch.setattr("builtins.input", lambda _: "Sara")
    with pytest.raises(ConfigError, match="not a phone number"):
        await cli._login(tmp_path)
    account.start_phone_auth.assert_not_called()


@pytest.mark.parametrize(
    ("step", "result", "problem"),
    [
        ("start_phone_auth", [AuthErrors.NUMBER_BANNED], "did not send a code: NUMBER_BANNED"),
        ("start_phone_auth", TimeoutError, r"Could not log in to Bale \(TimeoutError\)"),
        ("validate_code", [AuthErrors.WRONG_CODE], "Login failed: WRONG_CODE"),
    ],
)
async def test_a_failed_login_saves_nothing(account, tmp_path, step, result, problem):
    getattr(account, step).side_effect = result
    with pytest.raises(ConfigError, match=problem):
        await cli._login(tmp_path)
    account.session.close.assert_awaited_once()
    assert not (tmp_path / "session.bale").exists()


# ---- the command line ----


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("BALE_INBOX_HOME", str(tmp_path))
    settings = tmp_path / "config.env"
    settings.write_text(f"TELEGRAM_BOT_TOKEN={TOKEN}\nTELEGRAM_OWNER_ID={OWNER}\n")
    settings.chmod(0o600)
    root = logging.getLogger()
    handlers, level, umask = root.handlers[:], root.level, os.umask(0o077)
    yield tmp_path
    os.umask(umask)
    root.handlers[:] = handlers
    root.setLevel(level)


@pytest.mark.parametrize(
    ("command", "function"),
    [("login", "_login"), ("setup-bot", "_setup_bot"), ("check", "_check"), ("run", "_run")],
)
def test_each_command_does_its_own_work(home, monkeypatch, command, function):
    functions = {name: AsyncMock() for name in ("_login", "_setup_bot", "_check", "_run")}
    for name, replacement in functions.items():
        monkeypatch.setattr(cli, name, replacement)
    monkeypatch.setattr("sys.argv", ["bale-inbox", command])
    cli.main()
    expected = home if command == "login" else Config(home=home, bot_token=TOKEN, owner=OWNER)
    functions.pop(function).assert_awaited_once_with(expected)
    assert not any(other.called for other in functions.values())
    assert (home / "lock").exists() is (command == "run")


@pytest.mark.parametrize("module", ["bale_inbox", "bale_inbox.cli"])
def test_the_package_runs_as_a_module(home, monkeypatch, module):
    (home / "config.env").unlink()
    monkeypatch.setattr("sys.argv", ["bale-inbox", "check"])
    if module == "bale_inbox.cli":
        monkeypatch.delitem(sys.modules, module)
    with pytest.raises(SystemExit, match="Copy config.example.env there"):
        runpy.run_module(module, run_name="__main__")
