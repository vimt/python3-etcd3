import asyncio
import threading
import time
import uuid
from types import TracebackType
from typing import TYPE_CHECKING, List, Optional, Tuple, Type, cast

from . import etcdrpc, events, exceptions

if TYPE_CHECKING:
    from ._common import KVMetadata
    from .async_client import AsyncMultiEndpointEtcd3Client
    from .client import MultiEndpointEtcd3Client
    from .leases import AsyncLease, Lease


class Lock:
    """
    A distributed lock.

    This can be used as a context manager, with the lock being acquired and
    released as you would expect:

    .. code-block:: python

        etcd = etcd3.client()

        # create a lock that expires after 20 seconds, waiting up to 5
        # seconds for it (LockTimedOut is raised if it is not acquired)
        with etcd.lock('toot', ttl=20, timeout=5) as lock:
            # do something that requires the lock
            print(lock.is_acquired())

            # refresh the timeout on the lease
            lock.refresh()

    :param name: name of the lock
    :type name: string
    :param ttl: length of time for the lock to live for in seconds. The lock
                will be released after this time elapses, unless refreshed
    :type ttl: int
    :param timeout: how long the context manager waits to acquire the lock, in
                    seconds; `None` waits forever. If the lock is not
                    acquired in time, entering the `with` block raises
                    :class:`.LockTimedOut`. Has no effect on :meth:`acquire`.
                    It bounds the wait for the holder to release the lock:
                    each request to etcd is bounded by the client's timeout,
                    and without one may wait for as long as etcd does not
                    answer.
    :type timeout: float or None
    """

    lock_prefix = "/locks/"
    etcd_client: "MultiEndpointEtcd3Client"

    def __init__(
        self,
        name: str,
        ttl: int = 60,
        etcd_client: Optional["MultiEndpointEtcd3Client"] = None,
        timeout: Optional[float] = 10,
    ) -> None:
        self.name = name
        self.ttl = ttl
        self.timeout = timeout
        if etcd_client is not None:
            self.etcd_client = etcd_client

        self.key = self.lock_prefix + self.name
        self.lease: Optional[Lease] = None
        self.revision: int = 0
        # The latest compaction point etcd reported while waiting on the key.
        # Revisions below it are gone, so a watch must not start before it.
        self._compacted_revision: int = 0
        # store uuid as bytes, since it avoids having to decode each time we
        # need to compare
        self.uuid = uuid.uuid1().bytes

    def acquire(self, timeout: Optional[float] = 10) -> bool:
        """Acquire the lock.

        :params timeout: Maximum time to wait for the holder to release the
                         lock. `None` means forever, any other value equal
                         or greater than 0 is the number of seconds. Each
                         request to etcd is bounded by the client's timeout
                         instead, so with none set a request etcd does not
                         answer can outlast it.
        :returns: True if the lock has been acquired, False otherwise.

        """
        # A monotonic deadline: a system clock change cannot stretch or cut
        # the wait.
        deadline = None if timeout is None else time.monotonic() + timeout

        while True:
            if self._try_acquire():
                return True

            if deadline is not None and time.monotonic() >= deadline:
                return False

            self._wait_delete_event(deadline)

    def _try_acquire(self) -> bool:
        self.lease = self.etcd_client.lease(self.ttl)

        success, metadata = self.etcd_client.transaction(
            compare=[self.etcd_client.transactions.create(self.key) == 0],
            success=[self.etcd_client.transactions.put(self.key, self.uuid, lease=self.lease)],
            failure=[self.etcd_client.transactions.get(self.key)],
        )
        if success is True:
            put_response = cast(etcdrpc.ResponseOp, metadata[0])
            self.revision = put_response.response_put.header.revision
            return True
        range_kvs = cast(List[Tuple[bytes, "KVMetadata"]], metadata[0])
        self.revision = range_kvs[0][1].mod_revision
        self.lease = None
        return False

    def _wait_delete_event(self, deadline: Optional[float]) -> None:
        """Wait for the key to be deleted, until `deadline` (monotonic)."""
        start_revision = max(self.revision + 1, self._compacted_revision)
        try:
            event_iter, cancel = self.etcd_client.watch(self.key, start_revision=start_revision)
        except exceptions.WatchTimedOut:
            return
        except exceptions.RevisionCompactedError as err:
            # The holder's revision is older than the compaction point. Remember
            # the point and return: acquire() tries the key again first, since a
            # release before the compaction point is no longer visible to a
            # watch, and the next watch then starts from the compaction point.
            self._compacted_revision = err.compacted_revision
            return

        timer: Optional[threading.Timer] = None
        if deadline is not None:
            timer = threading.Timer(max(deadline - time.monotonic(), 0.0), cancel)
            timer.start()

        try:
            for event in event_iter:
                if isinstance(event, events.DeleteEvent):
                    break
        except exceptions.RevisionCompactedError as err:
            self._compacted_revision = err.compacted_revision
        finally:
            # Also on any other error ending the watch, such as a lost
            # connection, so the timer does not linger until the timeout.
            if timer is not None:
                timer.cancel()

            cancel()

    def release(self) -> bool:
        """Release the lock."""
        success, _ = self.etcd_client.transaction(
            compare=[self.etcd_client.transactions.value(self.key) == self.uuid],
            success=[self.etcd_client.transactions.delete(self.key)],
            failure=[],
        )
        return success

    def refresh(self) -> List[etcdrpc.LeaseKeepAliveResponse]:
        """Refresh the time to live on this lock."""
        if self.lease is not None:
            return self.lease.refresh()
        else:
            raise ValueError("No lease associated with this lock - have you acquired the lock yet?")

    def is_acquired(self) -> bool:
        """Check if this lock is currently acquired."""
        uuid, _ = self.etcd_client.get(self.key)

        if uuid is None:
            return False

        return uuid == self.uuid

    def __enter__(self) -> "Lock":
        # Never run the block without holding the lock.
        if not self.acquire(timeout=self.timeout):
            raise exceptions.LockTimedOut(f"lock {self.name!r} not acquired within {self.timeout}s")
        return self

    def __exit__(
        self,
        exception_type: Optional[Type[BaseException]],
        exception_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        self.release()


class AsyncLock:
    """
    A distributed lock of the asyncio client: :class:`Lock`, awaited.

    .. code-block:: python

        async with client.lock('toot', ttl=20, timeout=5) as lock:
            await lock.refresh()

    The parameters are those of :class:`Lock`.
    """

    lock_prefix = "/locks/"
    etcd_client: "AsyncMultiEndpointEtcd3Client"

    def __init__(
        self,
        name: str,
        ttl: int = 60,
        etcd_client: Optional["AsyncMultiEndpointEtcd3Client"] = None,
        timeout: Optional[float] = 10,
    ) -> None:
        self.name = name
        self.ttl = ttl
        self.timeout = timeout
        if etcd_client is not None:
            self.etcd_client = etcd_client

        self.key = self.lock_prefix + self.name
        self.lease: Optional[AsyncLease] = None
        self.revision: int = 0
        # The latest compaction point etcd reported while waiting on the key.
        self._compacted_revision: int = 0
        self.uuid = uuid.uuid1().bytes

    async def acquire(self, timeout: Optional[float] = 10) -> bool:
        """Acquire the lock; see :meth:`Lock.acquire`.

        :returns: True if the lock has been acquired, False otherwise.
        """
        deadline = None if timeout is None else time.monotonic() + timeout

        while True:
            if await self._try_acquire():
                return True

            if deadline is not None and time.monotonic() >= deadline:
                return False

            await self._wait_delete_event(deadline)

    async def _try_acquire(self) -> bool:
        self.lease = await self.etcd_client.lease(self.ttl)

        success, metadata = await self.etcd_client.transaction(
            compare=[self.etcd_client.transactions.create(self.key) == 0],
            success=[self.etcd_client.transactions.put(self.key, self.uuid, lease=self.lease)],
            failure=[self.etcd_client.transactions.get(self.key)],
        )
        if success is True:
            put_response = cast(etcdrpc.ResponseOp, metadata[0])
            self.revision = put_response.response_put.header.revision
            return True
        range_kvs = cast(List[Tuple[bytes, "KVMetadata"]], metadata[0])
        self.revision = range_kvs[0][1].mod_revision
        self.lease = None
        return False

    async def _wait_delete_event(self, deadline: Optional[float]) -> None:
        """Wait for the key to be deleted, until `deadline` (monotonic)."""
        start_revision = max(self.revision + 1, self._compacted_revision)
        try:
            event_iter, cancel = await self.etcd_client.watch(self.key, start_revision=start_revision)
        except exceptions.WatchTimedOut:
            return
        except exceptions.RevisionCompactedError as err:
            # See Lock._wait_delete_event.
            self._compacted_revision = err.compacted_revision
            return

        async def deleted() -> None:
            async for event in event_iter:
                if isinstance(event, events.DeleteEvent):
                    return

        remaining = None if deadline is None else max(deadline - time.monotonic(), 0.0)
        try:
            await asyncio.wait_for(deleted(), remaining)
        except asyncio.TimeoutError:
            pass
        except exceptions.RevisionCompactedError as err:
            self._compacted_revision = err.compacted_revision
        finally:
            cancel()

    async def release(self) -> bool:
        """Release the lock."""
        success, _ = await self.etcd_client.transaction(
            compare=[self.etcd_client.transactions.value(self.key) == self.uuid],
            success=[self.etcd_client.transactions.delete(self.key)],
            failure=[],
        )
        return success

    async def refresh(self) -> List[etcdrpc.LeaseKeepAliveResponse]:
        """Refresh the time to live on this lock."""
        if self.lease is not None:
            return await self.lease.refresh()
        raise ValueError("No lease associated with this lock - have you acquired the lock yet?")

    async def is_acquired(self) -> bool:
        """Check if this lock is currently acquired."""
        uuid, _ = await self.etcd_client.get(self.key)

        if uuid is None:
            return False

        return uuid == self.uuid

    async def __aenter__(self) -> "AsyncLock":
        # Never run the block without holding the lock.
        if not await self.acquire(timeout=self.timeout):
            raise exceptions.LockTimedOut(f"lock {self.name!r} not acquired within {self.timeout}s")
        return self

    async def __aexit__(
        self,
        exception_type: Optional[Type[BaseException]],
        exception_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        await self.release()
