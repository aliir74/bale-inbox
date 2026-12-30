"""Logging that cannot leak message text or credentials.

Exception messages are dropped, because some of them quote the data that caused them
(pydantic shows its input, aiohttp shows the URL). The type and the stack frames remain.
"""

from __future__ import annotations

import logging
import re
import sys
import traceback
from types import TracebackType

ExcInfo = tuple[type[BaseException], BaseException, TracebackType | None] | tuple[None, None, None]

_SECRETS = re.compile(
    r"(?<!\d)\d{6,}:[A-Za-z0-9_-]{30,}"  # Telegram bot token, also inside a URL
    r"|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"  # Bale session (JWT)
)


def describe(error: BaseException) -> str:
    frames = traceback.extract_tb(error.__traceback__)[-4:]
    where = " < ".join(f"{f.filename.rsplit('/', 1)[-1]}:{f.lineno}" for f in reversed(frames))
    return f"{type(error).__name__} at {where}" if where else type(error).__name__


class SafeFormatter(logging.Formatter):
    def formatException(self, ei: ExcInfo) -> str:  # noqa: N802 (logging's name)
        return describe(ei[1]) if ei[1] else ""

    def format(self, record: logging.LogRecord) -> str:
        return _SECRETS.sub("<redacted>", super().format(record))


def configure(level: str) -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(SafeFormatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.basicConfig(level=level.upper(), handlers=[handler], force=True)
    for noisy in ("aiohttp", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    # aiobale logs as "client" through a handler of its own, which would skip SafeFormatter.
    aiobale = logging.getLogger("client")
    aiobale.handlers.clear()
    aiobale.setLevel(logging.CRITICAL)
