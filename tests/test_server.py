import asyncio

import pytest

from pyredis.resp import Parser, encode
from pyredis.server import Server


class Conn:
    def __init__(self, reader, writer):
        self.r, self.w = reader, writer
        self.parser = Parser()
        self.pending = []

    async def call(self, *args):
        self.w.write(encode([a if isinstance(a, bytes) else str(a).encode() for a in args]))
        await self.w.drain()
        return await self.read()

    async def read(self):
        while not self.pending:
            data = await asyncio.wait_for(self.r.read(65536), 2)
            assert data, "connection closed"
            self.parser.feed(data)
            self.pending.extend(self.parser)
        return self.pending.pop(0)

    def close(self):
        self.w.close()


async def connect(port):
    return Conn(*await asyncio.open_connection("127.0.0.1", port))


@pytest.fixture
def run():
    loop = asyncio.new_event_loop()
    yield loop.run_until_complete
    loop.close()


def test_basic_commands(run):
    async def scenario():
        srv = Server()
        port = await srv.start(port=0)
        c = await connect(port)
        assert await c.call("PING") == "PONG"
        assert await c.call("SET", "greeting", "hello") == "OK"
        assert await c.call("GET", "greeting") == b"hello"
        assert await c.call("INCR", "hits") == 1
        assert await c.call("INCRBY", "hits", 10) == 11
        assert await c.call("RPUSH", "q", "a", "b") == 2
        assert await c.call("LRANGE", "q", 0, -1) == [b"a", b"b"]
        assert (await c.call("LPUSH", "greeting", "x")).startswith("WRONGTYPE")
        assert (await c.call("NOPE")).startswith("ERR unknown")
        assert (await c.call("GET")).startswith("ERR wrong number")
        assert await c.call("SET", "greeting", "again", "NX") is None
        c.close()
        await srv.stop()
    run(scenario())


def test_expiry_over_the_wire(run):
    async def scenario():
        srv = Server()
        port = await srv.start(port=0)
        c = await connect(port)
        await c.call("SET", "temp", "1", "PX", 150)
        assert await c.call("EXISTS", "temp") == 1
        await asyncio.sleep(0.3)
        assert await c.call("GET", "temp") is None
        c.close()
        await srv.stop()
    run(scenario())


def test_pubsub(run):
    async def scenario():
        srv = Server()
        port = await srv.start(port=0)
        sub, pub = await connect(port), await connect(port)
        assert await sub.call("SUBSCRIBE", "news") == [b"subscribe", b"news", 1]
        assert await pub.call("PUBLISH", "news", "hello") == 1
        assert await sub.read() == [b"message", b"news", b"hello"]
        assert (await sub.call("GET", "x")).startswith("ERR only")
        sub.close(); pub.close()
        await srv.stop()
    run(scenario())


def test_aof_persistence(run, tmp_path):
    aof = str(tmp_path / "data.aof")

    async def first():
        srv = Server(aof_path=aof)
        port = await srv.start(port=0)
        c = await connect(port)
        await c.call("SET", "a", "1")
        await c.call("RPUSH", "l", "x", "y")
        await c.call("HSET", "h", "f", "v")
        await c.call("DEL", "a")
        await c.call("SET", "b", "2")
        c.close()
        await srv.stop()

    async def second():
        srv = Server(aof_path=aof)
        port = await srv.start(port=0)
        c = await connect(port)
        assert await c.call("GET", "a") is None
        assert await c.call("GET", "b") == b"2"
        assert await c.call("LRANGE", "l", 0, -1) == [b"x", b"y"]
        assert await c.call("HGET", "h", "f") == b"v"
        c.close()
        await srv.stop()

    run(first())
    run(second())
