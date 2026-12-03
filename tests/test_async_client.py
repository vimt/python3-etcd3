"""
Tests for the asyncio client against a real etcd, and its parity with the
sync client.
"""

import inspect
import io

import grpc
import pytest

import etcd3
import etcd3.exceptions
from tests.conftest import delete_keys_definitely, new_async_client


@pytest.fixture
async def aetcd():
    delete_keys_definitely()
    client = await new_async_client()
    try:
        yield client
    finally:
        await client.close()
        delete_keys_definitely()


async def collect(async_iterable):
    return [item async for item in async_iterable]


@pytest.mark.integration
class TestAsyncKV:
    async def test_put_get(self, aetcd):
        await aetcd.put("/doot/a", "v")
        value, meta = await aetcd.get("/doot/a")
        assert value == b"v" and meta.key == b"/doot/a"
        assert await aetcd.get("/doot/missing") == (None, None)

    async def test_prefix_range_and_all(self, aetcd):
        for i in range(3):
            await aetcd.put(f"/doot/range/{i}", str(i))
        await aetcd.put("/other", "x")
        values = [v for v, _ in await collect(aetcd.get_prefix("/doot/range/"))]
        assert values == [b"0", b"1", b"2"]
        descending = await collect(
            aetcd.get_prefix("/doot/range/", sort_order="descend")
        )
        assert [v for v, _ in descending] == [b"2", b"1", b"0"]
        ranged = await collect(aetcd.get_range("/doot/range/1", "/doot/range/3"))
        assert [v for v, _ in ranged] == [b"1", b"2"]
        assert len(await collect(aetcd.get_all())) == 4

    async def test_delete(self, aetcd):
        await aetcd.put("/doot/d", "v")
        assert await aetcd.delete("/doot/d") is True
        assert await aetcd.delete("/doot/d") is False
        await aetcd.put("/doot/d", "v")
        response = await aetcd.delete("/doot/d", prev_kv=True, return_response=True)
        assert response.prev_kvs[0].value == b"v"
        await aetcd.put("/doot/p/1", "v")
        await aetcd.put("/doot/p/2", "v")
        assert (await aetcd.delete_prefix("/doot/p/")).deleted == 2

    async def test_put_if_not_exists_and_replace(self, aetcd):
        assert await aetcd.put_if_not_exists("/doot/x", "1") is True
        assert await aetcd.put_if_not_exists("/doot/x", "2") is False
        assert await aetcd.replace("/doot/x", "1", "3") is True
        assert await aetcd.replace("/doot/x", "1", "4") is False
        assert (await aetcd.get("/doot/x"))[0] == b"3"

    async def test_transaction(self, aetcd):
        await aetcd.put("/doot/t", "v")
        succeeded, responses = await aetcd.transaction(
            compare=[aetcd.transactions.value("/doot/t") == "v"],
            success=[
                aetcd.transactions.put("/doot/t2", "w"),
                aetcd.transactions.get("/doot/t"),
            ],
            failure=[],
        )
        assert succeeded is True
        assert responses[1][0][0] == b"v"
        assert (await aetcd.get("/doot/t2"))[0] == b"w"


@pytest.mark.integration
class TestAsyncLease:
    async def test_lease_lifecycle(self, aetcd):
        lease = await aetcd.lease(30)
        assert isinstance(lease, etcd3.AsyncLease)
        await aetcd.put("/doot/leased", "v", lease=lease)
        assert await lease.keys == [b"/doot/leased"]
        assert 0 < await lease.remaining_ttl <= 30
        assert await lease.granted_ttl == 30
        responses = await lease.refresh()
        assert responses[0].ID == lease.id and responses[0].TTL == 30
        await lease.revoke()
        assert await aetcd.get("/doot/leased") == (None, None)


@pytest.mark.integration
class TestAsyncMaintenance:
    async def test_status_members_hash(self, aetcd):
        status = await aetcd.status()
        assert status.version and status.leader is not None
        members = await collect(aetcd.members)
        assert members and all(isinstance(m, etcd3.AsyncMember) for m in members)
        assert isinstance(await aetcd.hash(), int)
        await aetcd.defragment()

    async def test_compact(self, aetcd):
        revision = (await aetcd.put("/doot/c", "1")).header.revision
        await aetcd.put("/doot/c", "2")
        await aetcd.compact(revision)
        with pytest.raises(grpc.RpcError):
            await aetcd.get("/doot/c", revision=revision - 1)

    async def test_alarms(self, aetcd):
        alarms = await aetcd.create_alarm()
        assert len(alarms) == 1
        assert len(await collect(aetcd.list_alarms())) == 1
        await aetcd.disarm_alarm()
        assert await collect(aetcd.list_alarms()) == []

    async def test_snapshot(self, aetcd):
        buf = io.BytesIO()
        await aetcd.snapshot(buf)
        assert buf.tell() > 0


class TestAsyncErrors:
    async def test_connection_failure(self):
        client = etcd3.AsyncEtcd3Client(port=1, timeout=2)
        try:
            with pytest.raises(etcd3.exceptions.ConnectionFailedError) as exc_info:
                await client.get("/doot")
            assert isinstance(exc_info.value.__cause__, grpc.RpcError)
            assert client.endpoint_in_use.is_failed()
        finally:
            await client.close()

    @pytest.mark.integration
    async def test_failover_to_a_working_endpoint(self, aetcd):
        good = aetcd.endpoint_in_use
        bad = etcd3.Endpoint("127.0.0.1", 1, secure=False)
        client = etcd3.AsyncMultiEndpointEtcd3Client(
            endpoints=[
                bad,
                etcd3.Endpoint(good.host, good.netloc.split(":")[1], secure=False),
            ],
            timeout=2,
            failover=True,
        )
        client._current_endpoint_label = bad.netloc
        try:
            with pytest.raises(etcd3.exceptions.ConnectionFailedError):
                await client.get("/doot")
            assert (await client.get("/doot")) == (None, None)
            assert client.endpoint_in_use is not bad
        finally:
            await client.close()

    def test_user_or_pwd_alone_raises(self):
        with pytest.raises(Exception, match="both user and password"):
            etcd3.AsyncEtcd3Client(user="usr")


# Sync methods the asyncio client does not have yet.
PENDING = {
    "add_watch_callback",
    "add_watch_prefix_callback",
    "cancel_watch",
    "get_watcher",
    "lock",
    "watch",
    "watch_once",
    "watch_once_response",
    "watch_prefix",
    "watch_prefix_once",
    "watch_prefix_once_response",
    "watch_prefix_response",
    "watch_response",
    "watcher",
}


def _public(cls):
    return {name for name in dir(cls) if not name.startswith("_")}


def _params(func):
    return [
        (p.name, p.kind, p.default) for p in inspect.signature(func).parameters.values()
    ]


@pytest.mark.parametrize(
    "sync_cls, async_cls",
    [
        (etcd3.MultiEndpointEtcd3Client, etcd3.AsyncMultiEndpointEtcd3Client),
        (etcd3.Etcd3Client, etcd3.AsyncEtcd3Client),
        (etcd3.Lease, etcd3.AsyncLease),
        (etcd3.Member, etcd3.AsyncMember),
    ],
)
def test_async_api_matches_the_sync_one(sync_cls, async_cls):
    """Every public method of the sync class has an asyncio counterpart with
    the same parameters, so the two APIs cannot drift apart."""
    sync_names = _public(sync_cls) - PENDING
    assert sync_names == _public(async_cls)
    for name in sync_names | {"__init__"}:
        sync_attr = inspect.getattr_static(sync_cls, name)
        async_attr = inspect.getattr_static(async_cls, name)
        assert type(sync_attr) is type(async_attr), name
        if callable(sync_attr) and not isinstance(sync_attr, type):
            func = getattr(sync_attr, "__func__", sync_attr)
            afunc = getattr(async_attr, "__func__", async_attr)
            assert _params(func) == _params(afunc), name


def test_async_client_factory_matches_client():
    assert _params(etcd3.client) == _params(etcd3.async_client)
