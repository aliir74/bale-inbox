"""Command line: log in to Bale, prepare the bot, check the setup, run the bridge."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import getpass
import os
import signal
import sys
from pathlib import Path

import aiohttp
from aiobale import Client
from aiobale.client.auth_cli import PhoneLoginCLI
from aiobale.enums import AuthErrors
from aiobale.exceptions import AiobaleError

from . import config as settings
from . import log
from .bale.client import BaleUser
from .bale.session import BaleError
from .bridge import Bridge
from .config import Config, ConfigError
from .store import IdentityMismatch, Store
from .telegram import Telegram, TelegramError

COMMANDS = [
    ("chats", "List chats and change a choice"),
    ("status", "Show the connection and the queues"),
    ("sync", "Sync this topic's chat"),
    ("ignore", "Stop syncing this topic's chat"),
    ("delete", "Stop syncing and delete this topic"),
    ("read", "Mark this topic's chat read on Bale"),
    ("help", "Show how this works"),
]


async def _login(home: Path) -> None:
    session = home / "session.bale"
    if session.exists():
        raise ConfigError(f"{session} exists already. Delete it first to log in again.")
    try:
        phone = PhoneLoginCLI.normalize_phone_number(input("Phone number of your Bale account: "))
    except ValueError:
        raise ConfigError("That is not a phone number.") from None
    client = Client(session_file=session)
    try:
        started = await client.start_phone_auth(phone)
        if isinstance(started, AuthErrors):
            raise ConfigError(f"Bale did not send a code: {started.name}")
        code = getpass.getpass("Code from Bale: ").strip()
        result = await client.validate_code(code, started.transaction_hash)
        if result == AuthErrors.PASSWORD_NEEDED:
            password = getpass.getpass("Two-step password: ")
            result = await client.validate_password(password, started.transaction_hash)
        if isinstance(result, AuthErrors):
            raise ConfigError(f"Login failed: {result.name}")
    except (AiobaleError, aiohttp.ClientError, OSError, TimeoutError) as error:
        raise ConfigError(f"Could not log in to Bale ({type(error).__name__}).") from None
    finally:
        await client.session.close()
    session.chmod(0o600)
    print("Logged in to Bale. The session file gives full access to the account. Keep it private.")


async def _setup_bot(config: Config) -> None:
    telegram = Telegram(config.bot_token, config.owner)
    try:
        await telegram.call(
            "setMySettings",
            {
                "has_topics_enabled": True,
                "allows_users_to_create_topics": False,
                "can_join_groups": False,
                "supports_inline_queries": False,
            },
        )
        commands = [{"command": name, "description": text} for name, text in COMMANDS]
        await telegram.call("setMyCommands", {"commands": commands})
        await _check_bot(telegram)
    finally:
        await telegram.close()
    print("The bot is ready: topics are on, and nobody can add it to a group.")


async def _check_bot(telegram: Telegram) -> int:
    me = await telegram.call("getMe")
    if not me.get("has_topics_enabled"):
        raise ConfigError("Topics are off for this bot. Run: bale-inbox setup-bot")
    return int(me["id"])


async def _check(config: Config) -> None:
    telegram = Telegram(config.bot_token, config.owner)
    try:
        await _check_bot(telegram)
        print("Telegram: the token works and topics are on.")
        await telegram.call("sendChatAction", {"chat_id": config.owner, "action": "typing"})
        print("Telegram: the bot can write to you.")
    finally:
        await telegram.close()
    _bale(config)
    print("Bale: a saved login is present. The connection itself is only tested by run.")


def _bale(config: Config) -> BaleUser:
    if not config.session_file.exists():
        raise ConfigError("Not logged in to Bale. Run: bale-inbox login")
    config.session_file.chmod(0o600)
    return BaleUser(config.session_file)


async def _run(config: Config) -> None:
    telegram = Telegram(config.bot_token, config.owner)
    store = Store(config.database)
    try:
        bot = await _check_bot(telegram)
        bale = _bale(config)
        try:
            store.bind(f"{bot}:{config.owner}:{bale.me}")
        except IdentityMismatch:
            raise ConfigError(
                f"{config.database} belongs to another bot, owner or Bale account. Topics would "
                "point at the wrong people. Restore the old settings, or move the file away."
            ) from None
        bridge = Bridge(
            store,
            bale,
            telegram,
            config.media,
            catch_up=config.catch_up,
            sweep_seconds=config.sweep_seconds,
            excluded_users=config.excluded_users,
            auto_sync_people=config.auto_sync_people,
        )
        work = asyncio.create_task(bridge.run())
        for number in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().add_signal_handler(number, work.cancel)
        try:
            await work
        except asyncio.CancelledError:
            pass
        except ExceptionGroup as group:
            if group.subgroup(TelegramError) is None:
                raise
            raise ConfigError("Telegram refused the bot token.") from None
        finally:
            await bale.close()
    finally:
        await telegram.close()
        store.close()


def _lock(home: Path) -> int:
    """Two bridges on one database could send a message twice, so only one may run."""
    handle = os.open(home / "lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise ConfigError("The bridge is already running.") from None
    return handle


def main() -> None:
    parser = argparse.ArgumentParser(prog="bale-inbox", description="Bale chats in Telegram topics")
    parser.add_argument("command", choices=["login", "setup-bot", "check", "run"])
    command = parser.parse_args().command
    os.umask(0o077)  # every file the bridge creates is private to this user
    home = settings.home()
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    home.chmod(0o700)
    try:
        if command == "login":
            log.configure("WARNING")
            asyncio.run(_login(home))
            return
        config = settings.load(home)
        log.configure(config.log_level)
        if command == "setup-bot":
            asyncio.run(_setup_bot(config))
        elif command == "check":
            asyncio.run(_check(config))
        else:
            _lock(home)
            asyncio.run(_run(config))
    except (ConfigError, BaleError, TelegramError) as error:
        sys.exit(f"bale-inbox: {error}")


if __name__ == "__main__":
    main()
