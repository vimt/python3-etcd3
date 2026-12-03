"""
Tests for the asyncio client against a real etcd, and its parity with the
sync client.
"""

import asyncio
import gc
import inspect
import io
import threading

import grpc
import pytest

import etcd3
import etcd3.async_watch
import etcd3.etcdrpc as etcdrpc
import etcd3.exceptions
import etcd3.watch
from etcd3.etcdrpc import kv_pb2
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
        descending = await collect(aetcd.get_prefix("/doot/range/", sort_order="descend"))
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
            success=[aetcd.transactions.put("/doot/t2", "w"), aetcd.transactions.get("/doot/t")],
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
    async def test_close_leaves_no_channel_open(self, aetcd):
        await aetcd.get("/doot/x")
        await aetcd.close()
        for endpoint in aetcd.endpoints.values():
            assert endpoint._channel is None  # no sync channel was created
            assert endpoint._aio_channel is None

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
            endpoints=[bad, etcd3.Endpoint(good.host, good.netloc.split(":")[1], secure=False)],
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


# Methods of the asyncio classes that are called without await.
NOT_AWAITED = {"cancel", "cancel_watch", "get_secure_creds", "get_watcher", "lock", "restart"}


def _public(cls):
    return {name for name in dir(cls) if not name.startswith("_")}


def _params(func):
    return [(p.name, p.kind, p.default) for p in inspect.signature(func).parameters.values()]


@pytest.mark.parametrize(
    "sync_cls, async_cls",
    [
        (etcd3.MultiEndpointEtcd3Client, etcd3.AsyncMultiEndpointEtcd3Client),
        (etcd3.Etcd3Client, etcd3.AsyncEtcd3Client),
        (etcd3.Lease, etcd3.AsyncLease),
        (etcd3.Member, etcd3.AsyncMember),
        (etcd3.Lock, etcd3.AsyncLock),
        (etcd3.watch.Watcher, etcd3.async_watch.AsyncWatcher),
    ],
)
def test_async_api_matches_the_sync_one(sync_cls, async_cls):
    """Every public method of the sync class has an asyncio counterpart with
    the same parameters, so the two APIs cannot drift apart."""
    sync_names = _public(sync_cls)
    assert sync_names == _public(async_cls)
    for name in sync_names | {"__init__"}:
        sync_attr = inspect.getattr_static(sync_cls, name)
        async_attr = inspect.getattr_static(async_cls, name)
        assert type(sync_attr) is type(async_attr), name
        if callable(sync_attr) and not isinstance(sync_attr, type):
            func = getattr(sync_attr, "__func__", sync_attr)
            afunc = getattr(async_attr, "__func__", async_attr)
            assert _params(func) == _params(afunc), name
            if name in NOT_AWAITED:
                assert not inspect.iscoroutinefunction(afunc), name


def test_async_client_factory_matches_client():
    assert _params(etcd3.client) == _params(etcd3.async_client)


async def wait_for(predicate, timeout=5):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "condition not met"
        await asyncio.sleep(0.01)


@pytest.mark.integration
class TestAsyncWatch:
    async def test_watch_events(self, aetcd):
        events, cancel = await aetcd.watch("/doot/w")
        await aetcd.put("/doot/w", "1")
        await aetcd.put("/doot/w", "2")
        await aetcd.delete("/doot/w")
        seen = []
        async for event in events:
            seen.append((type(event).__name__, event.value))
            if len(seen) == 3:
                cancel()
        assert seen == [("PutEvent", b"1"), ("PutEvent", b"2"), ("DeleteEvent", b"")]

    async def test_watch_prefix(self, aetcd):
        events, cancel = await aetcd.watch_prefix("/doot/wp/")
        await aetcd.put("/doot/wp/a", "1")
        await aetcd.put("/doot/other", "x")
        await aetcd.put("/doot/wp/b", "2")
        keys = []
        async for event in events:
            keys.append(event.key)
            if len(keys) == 2:
                break
        cancel()
        assert keys == [b"/doot/wp/a", b"/doot/wp/b"]

    async def test_watch_from_a_revision(self, aetcd):
        revision = (await aetcd.put("/doot/wr", "old")).header.revision
        await aetcd.put("/doot/wr", "new")
        event = await aetcd.watch_once("/doot/wr", timeout=5, start_revision=revision)
        assert event.value == b"old"

    async def test_watch_once(self, aetcd):
        async def put_later():
            await asyncio.sleep(0.2)
            await aetcd.put("/doot/wo", "v")

        task = asyncio.create_task(put_later())
        event = await aetcd.watch_once("/doot/wo", timeout=5)
        await task
        assert event.value == b"v"
        with pytest.raises(etcd3.exceptions.WatchTimedOut):
            await aetcd.watch_once("/doot/wo", timeout=0.2)
        assert await aetcd.watcher.is_idle()

    async def test_callbacks_plain_and_coroutine_run_in_order(self, aetcd):
        seen = []

        async def slow(response):
            await asyncio.sleep(0.05)
            seen.append(("slow", response.events[0].value))

        fast_id = await aetcd.add_watch_callback("/doot/cb", lambda r: seen.append(("fast", r.events[0].value)))
        slow_id = await aetcd.add_watch_callback("/doot/cb", slow)
        await aetcd.put("/doot/cb", "1")
        await aetcd.put("/doot/cb", "2")
        await wait_for(lambda: len(seen) == 4)
        # One callback at a time: a coroutine callback is awaited first.
        assert [v for _, v in seen] == [b"1", b"1", b"2", b"2"]
        aetcd.cancel_watch(fast_id)
        aetcd.cancel_watch(slow_id)
        assert await aetcd.watcher.is_idle()

    async def test_callback_cancels_its_own_watch(self, aetcd):
        seen = []

        def callback(response):
            seen.append(response)
            aetcd.cancel_watch(watch_id)

        watch_id = await aetcd.add_watch_callback("/doot/self", callback)
        await aetcd.put("/doot/self", "1")
        await aetcd.put("/doot/self", "2")
        await wait_for(lambda: seen)
        await asyncio.sleep(0.2)
        assert len(seen) == 1
        assert await aetcd.watcher.is_idle()

    async def test_callback_hit_by_a_cancel_keeps_the_dispatcher(self, aetcd):
        seen = []

        async def callback(response):
            seen.append(response.events[0].value)
            if len(seen) == 1:
                raise asyncio.CancelledError  # e.g. something it awaited was cancelled

        watch_id = await aetcd.add_watch_callback("/doot/cbcancel", callback)
        await aetcd.put("/doot/cbcancel", "1")
        await aetcd.put("/doot/cbcancel", "2")
        await wait_for(lambda: len(seen) == 2)
        assert seen == [b"1", b"2"]
        aetcd.cancel_watch(watch_id)

    async def test_watch_cancel_from_another_thread(self, aetcd):
        asyncio.get_running_loop().set_debug(True)  # flags non-thread-safe loop calls
        responses, cancel = await aetcd.watch_response("/doot/threadcancel")
        threading.Timer(0.1, cancel).start()
        got = await asyncio.wait_for(_collect(responses), 5)
        assert got == []
        for _ in range(100):
            if await aetcd.watcher.is_idle():
                break
            await asyncio.sleep(0.02)
        assert await aetcd.watcher.is_idle()

    async def test_compacted_revision(self, aetcd):
        first = (await aetcd.put("/doot/wc", "1")).header.revision
        last = (await aetcd.put("/doot/wc", "2")).header.revision
        await aetcd.compact(last)
        with pytest.raises(etcd3.exceptions.RevisionCompactedError):
            await aetcd.watch_once("/doot/wc", timeout=5, start_revision=first)

    async def test_dropped_iterator_cancels_its_watch(self, aetcd):
        events, cancel = await aetcd.watch("/doot/dropped")
        assert not await aetcd.watcher.is_idle()
        del events, cancel
        gc.collect()
        for _ in range(100):
            if await aetcd.watcher.is_idle():
                break
            await asyncio.sleep(0.02)
        assert await aetcd.watcher.is_idle()

    async def test_close_ends_the_watches(self, aetcd):
        seen = []
        await aetcd.add_watch_callback("/doot/closing", seen.append)
        await aetcd.watcher.close()
        assert seen == [None]

    async def test_cancelled_add_leaves_no_watch(self, aetcd):
        task = asyncio.create_task(aetcd.add_watch_callback("/doot/cancelled", lambda r: None))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        for _ in range(100):
            if await aetcd.watcher.is_idle():
                break
            await asyncio.sleep(0.02)
        assert await aetcd.watcher.is_idle()


async def _collect(iterator):
    return [item async for item in iterator]


@pytest.mark.integration
class TestAsyncLock:
    async def test_lock_acquire_release(self, aetcd):
        async with aetcd.lock("alock", ttl=10) as lock:
            assert await lock.is_acquired()
            assert (await lock.refresh())[0].TTL == 10
        assert not await lock.is_acquired()

    async def test_lock_timeout(self, aetcd):
        holder = aetcd.lock("alock2", ttl=10)
        assert await holder.acquire()
        try:
            with pytest.raises(etcd3.exceptions.LockTimedOut):
                async with aetcd.lock("alock2", ttl=10, timeout=0.3):
                    pass
            assert await aetcd.lock("alock2").acquire(timeout=0.2) is False
        finally:
            await holder.release()

    async def test_lock_waits_for_the_holder(self, aetcd):
        holder = aetcd.lock("alock3", ttl=10)
        assert await holder.acquire()

        async def release_later():
            await asyncio.sleep(0.3)
            await holder.release()

        task = asyncio.create_task(release_later())
        waiter = aetcd.lock("alock3", ttl=10)
        assert await waiter.acquire(timeout=5)
        await task
        await waiter.release()


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details=""):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


class AsyncFakeStream:
    """One stream of AsyncFakeWatchServer, as a grpc.aio call."""

    def __init__(self, server, index, request_iter):
        self.index = index
        self.requests = []
        self._server = server
        self._responses = asyncio.Queue()
        self._reader = asyncio.get_running_loop().create_task(self._read(request_iter))

    async def _read(self, request_iter):
        async for rq in request_iter:
            self.requests.append(rq)
            self._server.answer(self, rq)

    def send(self, **fields):
        self._responses.put_nowait(etcdrpc.WatchResponse(**fields))

    def fail(self, code, details=""):
        self._responses.put_nowait(FakeRpcError(code, details))

    def cancel(self):
        self._reader.cancel()
        self._responses.put_nowait(asyncio.CancelledError())

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = await self._responses.get()
        if isinstance(item, BaseException):
            raise item
        return item


class AsyncFakeWatchServer:
    """Answers creates in order with increasing watch ids, per stream."""

    def __init__(self, refuse=None):
        self.streams = []
        self._next_id = 100
        self._refuse = refuse

    def Watch(self, request_iter, **kwargs):
        self.streams.append(AsyncFakeStream(self, len(self.streams), request_iter))
        return self.streams[-1]

    def answer(self, stream, rq):
        if not rq.HasField("create_request"):
            return
        reason = self._refuse(stream.index) if self._refuse else None
        if reason is not None:
            stream.send(created=True, canceled=True, watch_id=-1, cancel_reason=reason)
            return
        self._next_id += 1
        stream.send(created=True, watch_id=self._next_id, header=etcdrpc.ResponseHeader(revision=9))

    def event(self, stream_index, watch_id, value, revision):
        kv = kv_pb2.KeyValue(key=b"/foo", value=value, mod_revision=revision)
        self.streams[stream_index].send(
            watch_id=watch_id,
            header=etcdrpc.ResponseHeader(revision=revision),
            events=[kv_pb2.Event(type=kv_pb2.Event.PUT, kv=kv)],
        )


class TestAsyncWatcherReconnect:
    """The asyncio driver of the shared watch state machine."""

    def _watcher(self, server, **kwargs):
        return etcd3.async_watch.AsyncWatcher(server, timeout=5, stream_factory=lambda: (server, None, None), **kwargs)

    async def test_resumes_after_the_last_delivered_revision(self):
        server = AsyncFakeWatchServer()
        watcher = self._watcher(server)
        values = []
        try:
            watch_id = await watcher.add_callback("/foo", lambda r: values.append(r.events[0].value), start_revision=3)
            server.event(0, 101, b"a", revision=5)
            await wait_for(lambda: values == [b"a"])

            server.streams[0].fail(grpc.StatusCode.UNAVAILABLE)
            await wait_for(lambda: len(server.streams) == 2 and server.streams[1].requests)
            assert server.streams[1].requests[0].create_request.start_revision == 6

            server.event(1, 102, b"b", revision=6)
            await wait_for(lambda: values == [b"a", b"b"])
            watcher.cancel(watch_id)
            await wait_for(lambda: len(server.streams[1].requests) == 2)
            assert server.streams[1].requests[1].cancel_request.watch_id == 102
        finally:
            await watcher.close()

    async def test_refused_token_is_renewed_and_the_create_retried(self):
        renewals = []

        async def renew():
            renewals.append(1)
            return True

        server = AsyncFakeWatchServer(refuse=lambda index: "etcdserver: invalid auth token" if index == 0 else None)
        watcher = self._watcher(server, renew_token=renew)
        try:
            assert isinstance(await watcher.add_callback("/foo", lambda r: None), int)
            assert renewals == [1] and len(server.streams) == 2
        finally:
            await watcher.close()

    async def test_failed_renewal_ends_the_create(self):
        async def renew():
            return False

        server = AsyncFakeWatchServer(refuse=lambda index: "etcdserver: invalid auth token")
        watcher = self._watcher(server, renew_token=renew)
        try:
            with pytest.raises(etcd3.exceptions.WatchCanceledError):
                await watcher.add_callback("/foo", lambda r: None)
        finally:
            await watcher.close()

    async def test_non_retryable_error_ends_the_watches(self):
        server = AsyncFakeWatchServer()
        watcher = self._watcher(server)
        seen = []
        try:
            await watcher.add_callback("/foo", seen.append)
            server.streams[0].fail(grpc.StatusCode.PERMISSION_DENIED)
            await wait_for(lambda: seen)
            assert seen[0].code() == grpc.StatusCode.PERMISSION_DENIED
            assert len(server.streams) == 1
        finally:
            await watcher.close()

    async def test_cancel_from_another_thread(self):
        server = AsyncFakeWatchServer()
        watcher = self._watcher(server)
        try:
            watch_id = await watcher.add_callback("/foo", lambda r: None)
            await asyncio.get_running_loop().run_in_executor(None, watcher.cancel, watch_id)
            await wait_for(lambda: len(server.streams[0].requests) == 2)
            assert await watcher.is_idle()
        finally:
            await watcher.close()
