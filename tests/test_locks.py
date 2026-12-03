"""
Tests for lock functionality.
"""

import threading
import time
from unittest import mock

import pytest

import etcd3
from tests.conftest import TestBase


class TestLocks(TestBase):
    def test_lock_acquire(self, etcd):
        lock = etcd.lock("lock-1", ttl=10)
        assert lock.acquire() is True
        assert etcd.get(lock.key)[0] is not None
        assert lock.acquire(timeout=0) is False
        assert lock.acquire(timeout=1) is False

    def test_lock_release(self, etcd):
        lock = etcd.lock("lock-2", ttl=10)
        assert lock.acquire() is True
        assert etcd.get(lock.key)[0] is not None
        assert lock.release() is True
        v, _ = etcd.get(lock.key)
        assert v is None
        assert lock.acquire() is True
        assert lock.release() is True
        assert lock.acquire(timeout=None) is True

    def test_lock_expire(self, etcd):
        lock = etcd.lock("lock-3", ttl=3)
        assert lock.acquire() is True
        assert etcd.get(lock.key)[0] is not None
        # wait for the lease to expire
        time.sleep(9)
        v, _ = etcd.get(lock.key)
        assert v is None

    def test_lock_refresh(self, etcd):
        lock = etcd.lock("lock-4", ttl=3)
        assert lock.acquire() is True
        assert etcd.get(lock.key)[0] is not None
        # sleep for the same total time as test_lock_expire, but refresh each
        # second
        for _ in range(9):
            time.sleep(1)
            lock.refresh()

        assert etcd.get(lock.key)[0] is not None

    def test_lock_is_acquired(self, etcd):
        lock1 = etcd.lock("lock-5", ttl=2)
        assert lock1.is_acquired() is False

        lock2 = etcd.lock("lock-5", ttl=2)
        lock2.acquire()
        assert lock2.is_acquired() is True
        lock2.release()

        lock3 = etcd.lock("lock-5", ttl=2)
        lock3.acquire()
        assert lock3.is_acquired() is True
        assert lock2.is_acquired() is False

    def test_lock_context_manager(self, etcd):
        with etcd.lock("lock-6", ttl=2) as lock:
            assert lock.is_acquired() is True
        assert lock.is_acquired() is False

    def test_contended_context_manager_raises_instead_of_entering(self, etcd):
        holder = etcd.lock("lock-ctx", ttl=30)
        assert holder.acquire() is True

        entered = False
        start = time.time()
        with pytest.raises(etcd3.exceptions.LockTimedOut):
            with etcd.lock("lock-ctx", ttl=30, timeout=1):
                entered = True
        assert not entered
        assert 1 <= time.time() - start < 5
        # The holder still owns the lock: the failed entry did not release it.
        assert holder.is_acquired() is True
        holder.release()

    def test_context_manager_waits_for_release_without_timeout(self, etcd):
        holder = etcd.lock("lock-ctx-none", ttl=30)
        assert holder.acquire() is True
        threading.Timer(1, holder.release).start()

        with etcd.lock("lock-ctx-none", ttl=30, timeout=None) as lock:
            assert lock.is_acquired() is True

    def test_lock_contended(self, etcd):
        lock1 = etcd.lock("lock-7", ttl=2)
        lock1.acquire()
        lock2 = etcd.lock("lock-7", ttl=2)
        lock2.acquire()
        assert lock1.is_acquired() is False
        assert lock2.is_acquired() is True

    def test_lock_double_acquire_release(self, etcd):
        lock = etcd.lock("lock-8", ttl=10)
        assert lock.acquire(0) is True
        assert lock.acquire(0) is False
        assert lock.release() is True

    def test_lock_acquire_none(self, etcd):
        lock = etcd.lock("lock-9", ttl=10)
        assert lock.acquire(None) is True
        # This will succeed after 10 seconds since the TTL will expire and the
        # lock is not refreshed
        assert lock.acquire(None) is True

    def test_lock_acquire_with_timeout(self, etcd):
        lock1 = etcd.lock("lock-10", ttl=10)
        lock2 = etcd.lock("lock-10", ttl=10)

        original_watch = etcd.watch
        watch_called = [0]

        def release_lock_before_watch(*args, **kwargs):
            watch_called[0] += 1
            # Simulates the case where key is expired before watch is called.
            # See https://github.com/kragniz/python-etcd3/issues/1107
            lock1.release()
            return original_watch(*args, **kwargs)

        original_transaction = etcd.transaction
        transaction_called = [0]

        def transaction_wrapper(*args, **kwargs):
            transaction_called[0] += 1
            return original_transaction(*args, **kwargs)

        assert lock1.acquire() is True
        with mock.patch.object(
            etcd3.Etcd3Client, "watch", wraps=release_lock_before_watch
        ):
            with mock.patch.object(
                etcd3.Etcd3Client, "transaction", wraps=transaction_wrapper
            ):
                assert lock2.acquire(timeout=5) is True

        # watch must be called only for lock2 once
        assert watch_called[0] == 1

        # transaction must be called once for lock1, twice for lock2
        assert transaction_called[0] == 3

    def test_lock_refresh_before_acquire_raises(self, etcd):
        lock = etcd.lock("lock-not-acquired")
        with pytest.raises(ValueError, match="No lease"):
            lock.refresh()


class TestLockContextManager:
    def test_failed_acquire_raises_and_skips_release(self):
        lock = etcd3.Lock("ctx", ttl=10, etcd_client=mock.Mock(), timeout=3)
        with mock.patch.object(lock, "acquire", return_value=False) as acquire:
            with mock.patch.object(lock, "release") as release:
                with pytest.raises(etcd3.exceptions.LockTimedOut, match="'ctx'"):
                    with lock:
                        pytest.fail("entered the block without the lock")
        acquire.assert_called_once_with(timeout=3)
        release.assert_not_called()


class TestLockDeadline:
    def test_a_slow_watch_create_does_not_outlast_the_timeout(self):
        # No client timeout, and etcd never answers the watch create.
        meta = mock.Mock(mod_revision=7)
        etcd_client = mock.Mock()
        etcd_client.transaction.return_value = (False, [[(b"holder", meta)]])
        create_timeouts = []

        def watch(key, start_revision, create_timeout):
            create_timeouts.append(create_timeout)
            time.sleep(create_timeout)
            raise etcd3.exceptions.WatchTimedOut()

        etcd_client.watch.side_effect = watch
        lock = etcd3.Lock("slow", ttl=10, etcd_client=etcd_client, timeout=0.5)

        start = time.monotonic()
        with pytest.raises(etcd3.exceptions.LockTimedOut):
            with lock:
                pytest.fail("entered the block without the lock")
        assert time.monotonic() - start < 1.5
        assert create_timeouts and all(t <= 0.5 for t in create_timeouts)


class TestLockCompaction:
    """Waiting on a holder whose revision etcd has already compacted away."""

    def _lock(self, etcd_client):
        lock = etcd3.Lock("compacted", ttl=10, etcd_client=etcd_client)
        # The revision a contended _try_acquire() would have recorded.
        lock.revision = 7
        return lock

    def test_compacted_create_is_not_raised_to_the_caller(self):
        etcd_client = mock.Mock()
        etcd_client.watch.side_effect = etcd3.exceptions.RevisionCompactedError(99)
        lock = self._lock(etcd_client)

        lock._wait_delete_event(deadline=time.monotonic() + 1)

        etcd_client.watch.assert_called_once_with(
            "/locks/compacted", start_revision=8, create_timeout=mock.ANY
        )

    def test_next_watch_starts_from_the_compaction_point(self):
        etcd_client = mock.Mock()
        etcd_client.watch.side_effect = [
            etcd3.exceptions.RevisionCompactedError(99),
            (iter([etcd3.events.DeleteEvent(mock.Mock())]), mock.Mock()),
        ]
        lock = self._lock(etcd_client)

        lock._wait_delete_event(deadline=None)
        lock._wait_delete_event(deadline=None)

        assert etcd_client.watch.call_args_list == [
            mock.call("/locks/compacted", start_revision=8, create_timeout=None),
            mock.call("/locks/compacted", start_revision=99, create_timeout=None),
        ]

    def test_compacted_watch_is_not_raised_to_the_caller(self):
        def event_iter():
            raise etcd3.exceptions.RevisionCompactedError(99)
            yield

        cancel = mock.Mock()
        etcd_client = mock.Mock()
        etcd_client.watch.return_value = (event_iter(), cancel)
        lock = self._lock(etcd_client)

        timers = []
        real_timer = threading.Timer

        def make_timer(*args, **kwargs):
            timer = real_timer(*args, **kwargs)
            timers.append(timer)
            return timer

        with mock.patch.object(etcd3.locks.threading, "Timer", make_timer):
            # A timeout long enough that a surviving timer would outlive the test.
            lock._wait_delete_event(deadline=time.monotonic() + 30)

        cancel.assert_called_once_with()
        assert lock._compacted_revision == 99
        assert len(timers) == 1
        timers[0].join(timeout=5)
        assert not timers[0].is_alive()

    def test_timer_is_cancelled_when_the_watch_fails(self):
        def event_iter():
            raise etcd3.exceptions.ConnectionFailedError()
            yield

        cancel = mock.Mock()
        etcd_client = mock.Mock()
        etcd_client.watch.return_value = (event_iter(), cancel)
        lock = self._lock(etcd_client)

        timers = []
        real_timer = threading.Timer

        def make_timer(*args, **kwargs):
            timer = real_timer(*args, **kwargs)
            timers.append(timer)
            return timer

        with mock.patch.object(etcd3.locks.threading, "Timer", make_timer):
            with pytest.raises(etcd3.exceptions.ConnectionFailedError):
                lock._wait_delete_event(deadline=time.monotonic() + 30)

        cancel.assert_called_once_with()
        assert len(timers) == 1
        timers[0].join(timeout=5)
        assert not timers[0].is_alive()


class TestLockCompactionIntegration(TestBase):
    def _compact_past(self, etcd, lock):
        for i in range(5):
            etcd.put("/compaction-filler", str(i))
        _, meta = etcd.get("/compaction-filler")
        assert meta.mod_revision > lock.revision + 1
        etcd.compact(meta.mod_revision)
        return meta.mod_revision

    def test_acquire_waits_on_a_holder_older_than_the_compaction(self, etcd):
        holder = etcd.lock("compacted-holder", ttl=30)
        assert holder.acquire() is True
        self._compact_past(etcd, holder)

        waiter = etcd.lock("compacted-holder", ttl=30)
        watch = mock.Mock(side_effect=etcd.watch)
        result = {}

        def acquire():
            with mock.patch.object(etcd, "watch", watch):
                result["acquired"] = waiter.acquire(timeout=10)

        thread = threading.Thread(target=acquire, daemon=True)
        thread.start()
        time.sleep(1)
        assert holder.release() is True
        thread.join(timeout=10)

        assert not thread.is_alive()
        assert result["acquired"] is True
        # One watch refused for compaction, then one that sees the release:
        # no retry loop against the compacted revision.
        assert watch.call_count == 2
        waiter.release()
