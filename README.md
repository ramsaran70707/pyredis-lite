# pyredis-lite

A Redis-compatible in-memory data store written from scratch in pure Python on top of `asyncio`. It speaks the real Redis wire protocol (RESP2), so you can talk to it with `redis-cli`, `redis-py` or any other Redis client.

## Features

- **RESP2 protocol**: an incremental parser that handles pipelining, TCP frames split at any byte, and inline commands (`telnet`-friendly)
- **Data types**: strings, lists (deque-backed) and hashes, with `WRONGTYPE` errors like real Redis
- **Key expiry**: lazy expiry on access plus an active background sweeper driven by a min-heap, so expired keys are freed even if nobody reads them
- **Pub/Sub**: `SUBSCRIBE`, `UNSUBSCRIBE` and `PUBLISH`, with subscribe-mode command restrictions
- **Persistence**: an append-only file (AOF) that logs every write command and is replayed on startup
- **No dependencies**: standard library only

## Supported commands

| Group | Commands |
|---|---|
| Connection | `PING` `ECHO` |
| Keys | `SET [NX\|XX] [EX s\|PX ms]` `GET` `DEL` `EXISTS` `KEYS pattern` `TYPE` `EXPIRE` `TTL` `PERSIST` `DBSIZE` `FLUSHALL` |
| Counters | `INCR` `DECR` `INCRBY` `DECRBY` |
| Lists | `LPUSH` `RPUSH` `LPOP` `RPOP` `LRANGE` `LLEN` |
| Hashes | `HSET` `HGET` `HDEL` `HGETALL` |
| Pub/Sub | `SUBSCRIBE` `UNSUBSCRIBE` `PUBLISH` |

## Quick start

```bash
python -m pyredis --port 6380 --aof appendonly.aof
```

In another terminal:

```bash
redis-cli -p 6380
127.0.0.1:6380> SET user:1 "Ada" EX 60
OK
127.0.0.1:6380> TTL user:1
(integer) 60
127.0.0.1:6380> RPUSH jobs build test deploy
(integer) 3
127.0.0.1:6380> LRANGE jobs 0 -1
1) "build"
2) "test"
3) "deploy"
```

Or from Python with `redis-py`:

```python
import redis
r = redis.Redis(port=6380)
r.set("counter", 0)
r.incrby("counter", 5)
print(r.get("counter"))  # b'5'
```

## Architecture

```
pyredis/
├── resp.py     # RESP encoder + incremental parser
├── store.py    # keyspace, data types, TTL heap
└── server.py   # asyncio TCP server, command dispatch, pub/sub, AOF
```

- **Command dispatch** is done by reflection: every `cmd_<name>` method on `Server` becomes a command, and argument-count errors are mapped to Redis-style error replies.
- **Expiry** keeps a `key -> deadline` map plus a heap of `(deadline, key)`. Stale heap entries (from overwritten TTLs) are skipped by checking them against the map, which avoids an O(n) heap removal.
- **The AOF** stores commands in RESP format, so replaying it reuses the same parser and dispatch path as live clients.

## Running tests

```bash
pip install -e ".[dev]"
pytest -v
```

The suite covers protocol edge cases (byte-by-byte feeding, pipelining), store semantics with an injectable fake clock, and end-to-end tests over real TCP sockets, including persistence across restarts.

## Possible extensions

- RDB-style snapshotting and AOF rewriting/compaction
- Sorted sets backed by a skip list
- `MULTI`/`EXEC` transactions
- Primary/replica replication

## License

MIT
