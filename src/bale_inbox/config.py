"""Settings, read from one private file next to the session and the database."""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values


class ConfigError(Exception):
    """Something the owner has to fix before the bridge can start."""


def home() -> Path:
    return Path(os.environ.get("BALE_INBOX_HOME") or Path.home() / ".bale-inbox").expanduser()


@dataclass(frozen=True, slots=True)
class Config:
    home: Path
    bot_token: str
    owner: int
    excluded_users: frozenset[int] = frozenset()
    auto_sync_people: bool = False
    catch_up: int = 500
    sweep_seconds: int = 300
    log_level: str = "INFO"

    @property
    def session_file(self) -> Path:
        return self.home / "session.bale"

    @property
    def database(self) -> Path:
        return self.home / "bridge.sqlite3"

    @property
    def media(self) -> Path:
        return self.home / "media"


def load(directory: Path) -> Config:
    path = directory / "config.env"
    if not path.exists():
        raise ConfigError(f"There is no {path}. Copy config.example.env there and fill it in.")
    if path.stat().st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise ConfigError(f"Other users can read {path}. Run: chmod 600 '{path}'")
    values = dotenv_values(path)

    def number(key: str, default: int | None = None, least: int = 1) -> int:
        raw = (values.get(key) or "").strip()
        if not raw and default is not None:
            return default
        if not raw.isdigit() or int(raw) < least:
            raise ConfigError(f"{key} must be a whole number of at least {least}.")
        return int(raw)

    token = (values.get("TELEGRAM_BOT_TOKEN") or "").strip()
    if ":" not in token:
        raise ConfigError("TELEGRAM_BOT_TOKEN is missing or is not a bot token.")
    excluded = (values.get("BALE_EXCLUDED_USER_IDS") or "").replace(",", " ").split()
    if not all(item.isdigit() for item in excluded):
        raise ConfigError("BALE_EXCLUDED_USER_IDS must be numbers separated by commas.")
    auto = (values.get("AUTO_SYNC_PEOPLE") or "no").strip().lower()
    if auto not in ("yes", "no"):
        raise ConfigError("AUTO_SYNC_PEOPLE must be yes or no.")
    return Config(
        home=directory,
        bot_token=token,
        owner=number("TELEGRAM_OWNER_ID"),
        excluded_users=frozenset(map(int, excluded)),
        auto_sync_people=auto == "yes",
        catch_up=number("CATCH_UP_LIMIT", 500),
        sweep_seconds=number("SWEEP_SECONDS", 300, least=60),
        log_level=(values.get("LOG_LEVEL") or "INFO").strip().upper(),
    )
