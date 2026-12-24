"""A protobuf writer for the fake Bale server, independent of the code under test."""

from __future__ import annotations


def _varint(value: int) -> bytes:
    value &= (1 << 64) - 1
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def pb(fields: dict[int, object]) -> bytes:
    """Encode {field number: int | str | bytes | dict | list of those}."""
    out = b""
    for number, value in fields.items():
        for item in value if isinstance(value, list) else [value]:
            if isinstance(item, int):
                out += _varint(number << 3) + _varint(int(item))
                continue
            if isinstance(item, dict):
                item = pb(item)
            elif isinstance(item, str):
                item = item.encode()
            out += _varint(number << 3 | 2) + _varint(len(item)) + item
    return out
