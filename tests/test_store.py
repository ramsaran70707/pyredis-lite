import pytest

from pyredis.store import Store, WrongTypeError


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def store(clock):
    return Store(clock=clock)


def test_lazy_expiry(store, clock):
    store.set(b"k", b"v")
    store.set_expiry(b"k", 10)
    assert store.ttl(b"k") == 10
    clock.t = 10.5
    assert store.get(b"k") is None
    assert store.ttl(b"k") == -2


def test_active_sweep(store, clock):
    for i in range(50):
        store.set(b"k%d" % i, b"v")
        store.set_expiry(b"k%d" % i, 1)
    store.set(b"forever", b"v")
    clock.t = 2
    assert store.sweep() == 50
    assert store.keys() == [b"forever"]


def test_set_clears_ttl(store):
    store.set(b"k", b"v")
    store.set_expiry(b"k", 5)
    store.set(b"k", b"v2")
    assert store.ttl(b"k") == -1


def test_incr_keeps_ttl(store):
    store.set(b"n", b"1")
    store.set_expiry(b"n", 100)
    assert store.incrby(b"n", 5) == 6
    assert store.ttl(b"n") == 100


def test_list_ops(store):
    store.rpush(b"l", b"a", b"b", b"c")
    store.lpush(b"l", b"z")
    assert store.lrange(b"l", 0, -1) == [b"z", b"a", b"b", b"c"]
    assert store.lrange(b"l", -2, -1) == [b"b", b"c"]
    assert store.lpop(b"l") == b"z"
    assert store.rpop(b"l") == b"c"
    assert store.llen(b"l") == 2


def test_empty_list_is_deleted(store):
    store.rpush(b"l", b"a")
    store.lpop(b"l")
    assert not store.exists(b"l")


def test_wrong_type(store):
    store.set(b"s", b"x")
    with pytest.raises(WrongTypeError):
        store.lpush(b"s", b"y")


def test_hash_ops(store):
    assert store.hset(b"h", [(b"a", b"1"), (b"b", b"2")]) == 2
    assert store.hset(b"h", [(b"a", b"9")]) == 0
    assert store.hget(b"h", b"a") == b"9"
    assert store.hdel(b"h", b"a", b"missing") == 1
    assert store.hgetall(b"h") == [b"b", b"2"]
