"""RESP2 (REdis Serialization Protocol) encoder and incremental parser."""
from __future__ import annotations

from typing import Any

CRLF = b"\r\n"


class ProtocolError(Exception):
    """Raised when the client sends bytes that are not valid RESP."""


class SimpleString(str):
    """Marker type so the encoder emits `+OK` instead of a bulk string."""


class RespError(str):
    """Marker type so the encoder emits `-ERR ...`."""


OK = SimpleString("OK")
PONG = SimpleString("PONG")


def encode(value: Any) -> bytes:
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, RespError):
        return b"-" + value.encode() + CRLF
    if isinstance(value, SimpleString):
        return b"+" + value.encode() + CRLF
    if isinstance(value, bool):
        return b":" + (b"1" if value else b"0") + CRLF
    if isinstance(value, int):
        return b":" + str(value).encode() + CRLF
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, (bytes, bytearray)):
        return b"$" + str(len(value)).encode() + CRLF + bytes(value) + CRLF
    if isinstance(value, (list, tuple)):
        return b"*" + str(len(value)).encode() + CRLF + b"".join(encode(v) for v in value)
    raise TypeError(f"cannot RESP-encode {type(value).__name__}")


class Parser:
    """Incremental parser: feed bytes, pull out complete values.

    Handles partial reads (TCP may split a command anywhere) and the
    inline-command form (`PING\\r\\n`) used by telnet/netcat users.
    """

    def __init__(self) -> None:
        self._buf = bytearray()

    def feed(self, data: bytes) -> None:
        self._buf.extend(data)

    def __iter__(self):
        while True:
            result = self._parse(0)
            if result is None:
                return
            value, consumed = result
            del self._buf[:consumed]
            yield value

    def _readline(self, pos: int):
        end = self._buf.find(CRLF, pos)
        if end == -1:
            return None
        return bytes(self._buf[pos:end]), end + 2

    def _parse(self, pos: int):
        if pos >= len(self._buf):
            return None
        prefix = self._buf[pos:pos + 1]
        line = self._readline(pos)
        if line is None:
            return None
        raw, nxt = line
        body = raw[1:]
        if prefix == b"+":
            return body.decode(), nxt
        if prefix == b"-":
            return RespError(body.decode()), nxt
        if prefix == b":":
            return int(body), nxt
        if prefix == b"$":
            n = int(body)
            if n == -1:
                return None, nxt
            if len(self._buf) < nxt + n + 2:
                return None
            data = bytes(self._buf[nxt:nxt + n])
            if self._buf[nxt + n:nxt + n + 2] != CRLF:
                raise ProtocolError("bulk string not terminated by CRLF")
            return data, nxt + n + 2
        if prefix == b"*":
            n = int(body)
            if n == -1:
                return None, nxt
            items = []
            cur = nxt
            for _ in range(n):
                sub = self._parse(cur)
                if sub is None:
                    return None
                item, cur = sub
                items.append(item)
            return items, cur
        # Inline command, e.g. "SET a 1"
        parts = raw.split()
        if not parts:
            return [], nxt
        return parts, nxt
