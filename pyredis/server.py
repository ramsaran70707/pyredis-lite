"""Asyncio TCP server speaking RESP, with pub/sub and append-only-file persistence."""
from __future__ import annotations

import argparse
import asyncio
import fnmatch
import logging
import os
from collections import defaultdict
from typing import Awaitable, Callable

from .resp import OK, PONG, Parser, ProtocolError, RespError, encode
from .store import Store, WrongTypeError

log = logging.getLogger("pyredis")

WRONGTYPE = RespError("WRONGTYPE Operation against a key holding the wrong kind of value")

# Commands that change state and must be written to the AOF.
WRITE_COMMANDS = {
    b"SET", b"DEL", b"EXPIRE", b"PERSIST", b"INCR", b"INCRBY", b"DECR", b"DECRBY",
    b"LPUSH", b"RPUSH", b"LPOP", b"RPOP", b"HSET", b"HDEL", b"FLUSHALL",
}


class Client:
    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.channels: set[bytes] = set()

    def send(self, value) -> None:
        self.writer.write(encode(value))


class Server:
    def __init__(self, aof_path: str | None = None, store: Store | None = None) -> None:
        self.store = store or Store()
        self.aof_path = aof_path
        self._aof = None
        self.subscribers: dict[bytes, set[Client]] = defaultdict(set)
        self._server: asyncio.base_events.Server | None = None
        self._sweeper: asyncio.Task | None = None
        self.commands: dict[bytes, Callable] = {
            name[4:].upper().encode(): getattr(self, name)
            for name in dir(self) if name.startswith("cmd_")
        }

    # ---- lifecycle ----------------------------------------------------
    async def start(self, host: str = "127.0.0.1", port: int = 6380) -> int:
        if self.aof_path:
            self._replay_aof()
            self._aof = open(self.aof_path, "ab")
        self._server = await asyncio.start_server(self._handle, host, port)
        self._sweeper = asyncio.create_task(self._sweep_loop())
        return self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._sweeper:
            self._sweeper.cancel()
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        if self._aof:
            self._aof.close()

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(0.1)
            self.store.sweep()

    def _replay_aof(self) -> None:
        if not os.path.exists(self.aof_path):
            return
        parser = Parser()
        with open(self.aof_path, "rb") as f:
            parser.feed(f.read())
        n = 0
        for cmd in parser:
            self.execute(None, cmd, replay=True)
            n += 1
        log.info("replayed %d commands from %s", n, self.aof_path)

    # ---- connection handling -----------------------------------------
    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        client = Client(writer)
        parser = Parser()
        try:
            while data := await reader.read(65536):
                parser.feed(data)
                try:
                    for cmd in parser:
                        if cmd:
                            result = self.execute(client, cmd)
                            if result is not NotImplemented:
                                client.send(result)
                except ProtocolError as e:
                    client.send(RespError(f"ERR Protocol error: {e}"))
                    break
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            for ch in client.channels:
                self.subscribers[ch].discard(client)
            writer.close()

    def execute(self, client: Client | None, cmd: list, replay: bool = False):
        name = cmd[0].upper() if isinstance(cmd[0], bytes) else str(cmd[0]).upper().encode()
        args = [a if isinstance(a, bytes) else str(a).encode() for a in cmd[1:]]
        handler = self.commands.get(name)
        if handler is None:
            return RespError(f"ERR unknown command '{name.decode()}'")
        if client and client.channels and name not in {b"SUBSCRIBE", b"UNSUBSCRIBE", b"PING"}:
            return RespError("ERR only (UN)SUBSCRIBE / PING allowed in subscribe mode")
        try:
            result = handler(client, *args)
        except TypeError:
            return RespError(f"ERR wrong number of arguments for '{name.decode().lower()}' command")
        except WrongTypeError:
            return WRONGTYPE
        except ValueError as e:
            return RespError(f"ERR {e}")
        if name in WRITE_COMMANDS and self._aof and not replay:
            self._aof.write(encode([name, *args]))
            self._aof.flush()
        return result

    # ---- commands: connection ----------------------------------------
    def cmd_ping(self, client, msg=None):
        return msg if msg is not None else PONG

    def cmd_echo(self, client, msg):
        return msg

    # ---- commands: keys ----------------------------------------------
    def cmd_set(self, client, key, value, *opts):
        opts = [o.upper() for o in opts]
        exists = self.store.exists(key)
        if b"NX" in opts and exists or b"XX" in opts and not exists:
            return None
        self.store.set(key, value)
        for flag, scale in ((b"EX", 1), (b"PX", 0.001)):
            if flag in opts:
                i = opts.index(flag)
                if i + 1 >= len(opts):
                    raise ValueError("syntax error")
                self.store.set_expiry(key, int(opts[i + 1]) * scale)
        return OK

    def cmd_get(self, client, key):
        return self.store.get(key)

    def cmd_del(self, client, *keys):
        if not keys:
            raise TypeError
        return sum(self.store.delete(k) for k in keys)

    def cmd_exists(self, client, *keys):
        return sum(self.store.exists(k) for k in keys)

    def cmd_keys(self, client, pattern):
        pat = pattern.decode()
        return [k for k in self.store.keys() if fnmatch.fnmatchcase(k.decode(errors="replace"), pat)]

    def cmd_type(self, client, key):
        from .resp import SimpleString
        return SimpleString(self.store.type_of(key))

    def cmd_expire(self, client, key, seconds):
        return int(self.store.set_expiry(key, int(seconds)))

    def cmd_ttl(self, client, key):
        return self.store.ttl(key)

    def cmd_persist(self, client, key):
        return int(self.store.persist(key))

    def cmd_dbsize(self, client):
        return len(self.store)

    def cmd_flushall(self, client):
        self.store.flush()
        return OK

    # ---- commands: counters ------------------------------------------
    def cmd_incr(self, client, key):
        return self.store.incrby(key, 1)

    def cmd_decr(self, client, key):
        return self.store.incrby(key, -1)

    def cmd_incrby(self, client, key, delta):
        return self.store.incrby(key, int(delta))

    def cmd_decrby(self, client, key, delta):
        return self.store.incrby(key, -int(delta))

    # ---- commands: lists ---------------------------------------------
    def cmd_lpush(self, client, key, value, *more):
        return self.store.lpush(key, value, *more)

    def cmd_rpush(self, client, key, value, *more):
        return self.store.rpush(key, value, *more)

    def cmd_lpop(self, client, key):
        return self.store.lpop(key)

    def cmd_rpop(self, client, key):
        return self.store.rpop(key)

    def cmd_lrange(self, client, key, start, stop):
        return self.store.lrange(key, int(start), int(stop))

    def cmd_llen(self, client, key):
        return self.store.llen(key)

    # ---- commands: hashes --------------------------------------------
    def cmd_hset(self, client, key, *fv):
        if not fv or len(fv) % 2:
            raise TypeError
        return self.store.hset(key, list(zip(fv[::2], fv[1::2])))

    def cmd_hget(self, client, key, field):
        return self.store.hget(key, field)

    def cmd_hdel(self, client, key, field, *more):
        return self.store.hdel(key, field, *more)

    def cmd_hgetall(self, client, key):
        return self.store.hgetall(key)

    # ---- commands: pub/sub -------------------------------------------
    def cmd_subscribe(self, client, channel, *more):
        for ch in (channel, *more):
            client.channels.add(ch)
            self.subscribers[ch].add(client)
            client.send([b"subscribe", ch, len(client.channels)])
        return NotImplemented  # replies already sent

    def cmd_unsubscribe(self, client, *channels):
        for ch in channels or list(client.channels):
            client.channels.discard(ch)
            self.subscribers[ch].discard(client)
            client.send([b"unsubscribe", ch, len(client.channels)])
        return NotImplemented

    def cmd_publish(self, client, channel, message):
        subs = list(self.subscribers.get(channel, ()))
        for sub in subs:
            sub.send([b"message", channel, message])
        return len(subs)


def main() -> None:
    ap = argparse.ArgumentParser(description="pyredis-lite: a Redis-compatible server")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6380)
    ap.add_argument("--aof", default=None, help="append-only file path for persistence")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    async def run():
        srv = Server(aof_path=args.aof)
        port = await srv.start(args.host, args.port)
        log.info("listening on %s:%d", args.host, port)
        await asyncio.Event().wait()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
