"""Exact protobuf reader for the few Bale messages the bridge depends on.

aiobale decodes without a schema, so it has to guess whether a byte string is text or a
nested message. A short text that happens to parse as protobuf (common with emoji) is
decoded as a nested message, fails aiobale's models and is dropped without an error.
Reading each field by its known type avoids the guess.
"""

from __future__ import annotations

# Message has methods named int and bytes, which hide the types in its annotations.
_Int = int
_Bytes = bytes


class WireError(ValueError):
    """The bytes are not a valid protobuf message."""


def _varint(data: bytes, pos: int) -> tuple[int, int]:
    result = shift = 0
    while True:
        if pos >= len(data) or shift > 63:
            raise WireError("bad varint")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


def _signed(value: int) -> int:
    value &= (1 << 64) - 1
    return value - (1 << 64) if value >> 63 else value


class Message:
    """One decoded message. A missing field reads as protobuf's default value."""

    __slots__ = ("_fields",)

    def __init__(self, data: _Bytes) -> None:
        self._fields: dict[int, list[int | bytes]] = {}
        data = bytes(data)
        pos = 0
        while pos < len(data):
            tag, pos = _varint(data, pos)
            number, kind = tag >> 3, tag & 7
            value: int | bytes
            if number == 0:
                raise WireError("bad field number")
            if kind == 0:
                raw, pos = _varint(data, pos)
                value = _signed(raw)
            elif kind in (1, 5):
                size = 8 if kind == 1 else 4
                value, pos = data[pos : pos + size], pos + size
            elif kind == 2:
                size, pos = _varint(data, pos)
                value, pos = data[pos : pos + size], pos + size
            else:
                raise WireError(f"unsupported wire type {kind}")
            if pos > len(data):
                raise WireError("truncated field")
            self._fields.setdefault(number, []).append(value)

    @property
    def numbers(self) -> list[_Int]:
        return sorted(self._fields)

    def has(self, number: _Int) -> bool:
        return number in self._fields

    def int(self, number: _Int) -> _Int:
        value = self._fields.get(number, [0])[-1]
        return value if isinstance(value, int) else 0

    def bytes(self, number: _Int) -> _Bytes:
        value = self._fields.get(number, [b""])[-1]
        return value if isinstance(value, bytes) else b""

    def text(self, number: _Int) -> str:
        return self.bytes(number).decode("utf-8", errors="replace")

    def sub(self, number: _Int) -> Message | None:
        value = self._fields.get(number, [None])[-1]
        return Message(value) if isinstance(value, bytes) else None

    def subs(self, number: _Int) -> list[Message]:
        return [Message(v) for v in self._fields.get(number, []) if isinstance(v, bytes)]

    # Bale wraps optional scalars as {1: value}. Which profile fields are wrapped is only
    # known from aiobale's clean-up code, so these two accept both forms. They are used for
    # names and flags, never for message text.

    def loose_int(self, number: _Int) -> _Int:
        value = self._fields.get(number, [0])[-1]
        if isinstance(value, int):
            return value
        try:
            return Message(value).int(1)
        except WireError:
            return 0

    def loose_text(self, number: _Int) -> str:
        raw = self.bytes(number)
        if raw[:1] == b"\n":  # tag of a length-delimited field 1
            try:
                return Message(raw).text(1)
            except WireError:
                pass
        return raw.decode("utf-8", errors="replace")
