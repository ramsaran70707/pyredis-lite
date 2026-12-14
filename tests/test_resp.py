import pytest

from pyredis.resp import OK, Parser, RespError, encode


def test_encode_types():
    assert encode(OK) == b"+OK\r\n"
    assert encode(RespError("ERR x")) == b"-ERR x\r\n"
    assert encode(42) == b":42\r\n"
    assert encode(b"hi") == b"$2\r\nhi\r\n"
    assert encode(None) == b"$-1\r\n"
    assert encode([b"a", 1]) == b"*2\r\n$1\r\na\r\n:1\r\n"


def test_parser_handles_split_frames():
    frame = encode([b"SET", b"key", b"value"])
    p = Parser()
    out = []
    for i in range(len(frame)):  # feed one byte at a time
        p.feed(frame[i:i + 1])
        out.extend(p)
    assert out == [[b"SET", b"key", b"value"]]


def test_parser_pipelined_commands():
    p = Parser()
    p.feed(encode([b"PING"]) + encode([b"GET", b"k"]))
    assert list(p) == [[b"PING"], [b"GET", b"k"]]


def test_inline_command():
    p = Parser()
    p.feed(b"SET a 1\r\n")
    assert list(p) == [[b"SET", b"a", b"1"]]


@pytest.mark.parametrize("value", [b"", b"x" * 1000, [], [[b"nested"]]])
def test_roundtrip(value):
    p = Parser()
    p.feed(encode(value))
    assert list(p) == [value]
