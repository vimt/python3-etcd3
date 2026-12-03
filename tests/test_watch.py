"""
Tests for watch functionality.
"""

import threading
import time
from unittest import mock

import grpc
import pytest

import etcd3
import etcd3.etcdrpc as etcdrpc
import etcd3.exceptions
import etcd3.utils as utils
from tests.conftest import TestBase


class TestWatch(TestBase):
    class MockedException(grpc.RpcError):
        def __init__(self, code):
            self._code = code

        def code(self):
            return self._code

    def test_new_watch_error(self, etcd):
        # Trigger a failure while waiting on the new watch condition
        with mock.patch.object(
            etcd.watcher._new_watch_cond, "wait", side_effect=ValueError
        ):
            with pytest.raises(ValueError):
                etcd.watch("/foo")

        # Ensure a new watch can be created
        events, cancel = etcd.watch("/foo")
        etcd.put("/foo", "42")
        next(events)
        cancel()

    def test_watch_key(self, etcd):
        def update_etcd(v):
            etcd.put("/doot/watch", v)
            value, _ = etcd.get("/doot/watch")
            assert value == utils.to_bytes(v)

        def update_key():
            # sleep to make watch can get the event
            time.sleep(3)
            update_etcd("0")
            time.sleep(1)
            update_etcd("1")
            time.sleep(1)
            update_etcd("2")
            time.sleep(1)
            update_etcd("3")
            time.sleep(1)

        t = threading.Thread(name="update_key", target=update_key)
        t.start()

        change_count = 0
        events_iterator, cancel = etcd.watch(b"/doot/watch")
        for event in events_iterator:
            assert event.key == b"/doot/watch"
            assert event.value == utils.to_bytes(str(change_count))

            # if cancel worked, we should not receive event 3
            assert event.value != utils.to_bytes("3")

            change_count += 1
            if change_count > 2:
                # if cancel not work, we will block in this for-loop forever
                cancel()

        t.join()

    def test_watch_key_with_revision_compacted(self, etcd):
        # Some data to compact; revisions are relative so the test does not
        # depend on running against a freshly started etcd
        compact_revision = etcd.put("/random", "1").header.revision

        def update_etcd(v):
            etcd.put("/watchcompation", v)
            value, _ = etcd.get("/watchcompation")
            assert value == utils.to_bytes(v)

        def update_key():
            # sleep to make watch can get the event
            time.sleep(3)
            update_etcd("0")
            time.sleep(1)
            update_etcd("1")
            time.sleep(1)
            update_etcd("2")
            time.sleep(1)
            update_etcd("3")
            time.sleep(1)

        t = threading.Thread(name="update_key", target=update_key)
        t.start()

        def watch_compacted_revision_test():
            events_iterator, cancel = etcd.watch(b"/watchcompation", start_revision=1)

            error_raised = False
            compacted_revision = 0
            try:
                next(events_iterator)
            except Exception as err:
                error_raised = True
                assert isinstance(err, etcd3.exceptions.RevisionCompactedError)
                compacted_revision = err.compacted_revision

            assert error_raised is True
            assert compacted_revision == compact_revision

            change_count = 0
            events_iterator, cancel = etcd.watch(
                b"/watchcompation", start_revision=compacted_revision
            )
            for event in events_iterator:
                assert event.key == b"/watchcompation"
                assert event.value == utils.to_bytes(str(change_count))

                # if cancel worked, we should not receive event 3
                assert event.value != utils.to_bytes("3")

                change_count += 1
                if change_count > 2:
                    cancel()

        # Compact etcd and test watcher
        etcd.compact(compact_revision)

        watch_compacted_revision_test()

        t.join()

    def test_watch_exception_during_watch(self, etcd):
        def pass_exception_to_callback(callback):
            time.sleep(1)
            callback(self.MockedException(grpc.StatusCode.UNAVAILABLE))

        def add_callback_mock(*args, **kwargs):
            callback = args[1]
            t = threading.Thread(
                name="pass_exception_to_callback",
                target=pass_exception_to_callback,
                args=[callback],
            )
            t.start()
            return 1

        watcher_mock = mock.MagicMock()
        watcher_mock.add_callback = add_callback_mock
        etcd.watcher = watcher_mock

        events_iterator, cancel = etcd.watch("foo")

        with pytest.raises(etcd3.exceptions.ConnectionFailedError):
            for _ in events_iterator:
                pass

    def test_watch_timeout_on_establishment(self, etcd):
        foo_etcd = etcd3.client(timeout=3)

        def slow_watch_mock(*args, **kwargs):
            time.sleep(4)
            return []

        foo_etcd.watcher._watch_stub.Watch = slow_watch_mock  # noqa

        with pytest.raises(etcd3.exceptions.WatchTimedOut):
            foo_etcd.watch("foo")

    def test_watch_prefix(self, etcd):
        def update_etcd(v):
            etcd.put("/doot/watch/prefix/" + v, v)
            value, _ = etcd.get("/doot/watch/prefix/" + v)
            assert value == utils.to_bytes(v)

        def update_key():
            # sleep to make watch can get the event
            time.sleep(3)
            update_etcd("0")
            time.sleep(1)
            update_etcd("1")
            time.sleep(1)
            update_etcd("2")
            time.sleep(1)
            update_etcd("3")
            time.sleep(1)

        t = threading.Thread(name="update_key_prefix", target=update_key)
        t.start()

        change_count = 0
        events_iterator, cancel = etcd.watch_prefix("/doot/watch/prefix/")
        for event in events_iterator:
            assert event.key == utils.to_bytes(f"/doot/watch/prefix/{change_count}")
            assert event.value == utils.to_bytes(str(change_count))

            # if cancel worked, we should not receive event 3
            assert event.value != utils.to_bytes("3")

            change_count += 1
            if change_count > 2:
                # if cancel not work, we will block in this for-loop forever
                cancel()

        t.join()

    def test_watch_prefix_callback(self, etcd):
        def update_etcd(v):
            etcd.put("/doot/watch/prefix/callback/" + v, v)
            value, _ = etcd.get("/doot/watch/prefix/callback/" + v)
            assert value == utils.to_bytes(v)

        def update_key():
            # sleep to make watch can get the event
            time.sleep(3)
            update_etcd("0")
            time.sleep(1)
            update_etcd("1")
            time.sleep(1)

        events = []

        def callback(event):
            events.extend(event.events)

        t = threading.Thread(name="update_key_prefix", target=update_key)
        t.start()

        watch_id = etcd.add_watch_prefix_callback(
            "/doot/watch/prefix/callback/", callback
        )

        t.join()
        etcd.cancel_watch(watch_id)

        assert len(events) == 2
        assert events[0].key.decode() == "/doot/watch/prefix/callback/0"
        assert events[0].value.decode() == "0"
        assert events[1].key.decode() == "/doot/watch/prefix/callback/1"
        assert events[1].value.decode() == "1"

    def test_watch_prefix_callback_with_filter(self, etcd):
        def update_etcd(v):
            etcd.put("/doot/watch/prefix/callback/" + v, v)
            value, _ = etcd.get("/doot/watch/prefix/callback/" + v)
            assert value == utils.to_bytes(v)

        def delete_etcd(v):
            etcd.delete("/doot/watch/prefix/callback/" + v)

        def update_key():
            time.sleep(3)
            update_etcd("0")
            time.sleep(1)
            update_etcd("1")
            time.sleep(1)
            delete_etcd("1")
            time.sleep(1)

        events = []

        def callback(event):
            events.extend(event.events)

        t = threading.Thread(name="update_key_prefix", target=update_key)
        t.start()

        watch_id = etcd.add_watch_prefix_callback(
            "/doot/watch/prefix/callback/",
            callback,
            filters=[etcdrpc.WatchCreateRequest.FilterType.Value("NODELETE")],
        )

        t.join()
        etcd.cancel_watch(watch_id)

        assert len(events) == 2
        assert events[0].key.decode() == "/doot/watch/prefix/callback/0"
        assert events[0].value.decode() == "0"
        assert events[1].key.decode() == "/doot/watch/prefix/callback/1"
        assert events[1].value.decode() == "1"

    def test_sequential_watch_prefix_once(self, etcd):
        try:
            etcd.watch_prefix_once("/doot/", 1)
        except etcd3.exceptions.WatchTimedOut:
            pass
        try:
            etcd.watch_prefix_once("/doot/", 1)
        except etcd3.exceptions.WatchTimedOut:
            pass
        try:
            etcd.watch_prefix_once("/doot/", 1)
        except etcd3.exceptions.WatchTimedOut:
            pass

    def test_watch_responses(self, etcd):
        # Test watch_response & watch_once_response
        revision = etcd.put("/doot/watch", "0").header.revision
        etcd.put("/doot/watch", "1")
        responses_iterator, cancel = etcd.watch_response(
            "/doot/watch", start_revision=revision
        )

        response_1 = next(responses_iterator)
        cancel()
        response_2 = etcd.watch_once_response("/doot/watch", start_revision=revision)

        for response in [response_1, response_2]:
            count = 0
            # check that the response contains the etcd revision
            assert response.header.revision > 0
            assert len(response.events) == 2
            for event in response.events:
                assert event.key == b"/doot/watch"
                assert event.value == utils.to_bytes(str(count))
                count += 1

        # Test watch_prefix_response & watch_prefix_once_response
        success_ops = [
            etcd.transactions.put("/doot/watch/prefix/0", "0"),
            etcd.transactions.put("/doot/watch/prefix/1", "1"),
        ]
        revision = etcd.transaction([], success_ops, [])[1][
            0
        ].response_put.header.revision

        responses_iterator, cancel = etcd.watch_prefix_response(
            "/doot/watch/prefix/", start_revision=revision
        )

        response_1 = next(responses_iterator)
        cancel()
        response_2 = etcd.watch_prefix_once_response(
            "/doot/watch/prefix/", start_revision=revision
        )

        for response in [response_1, response_2]:
            count = 0
            assert response.header.revision == revision
            assert len(response.events) == 2
            for event in response.events:
                assert event.key == utils.to_bytes(f"/doot/watch/prefix/{count}")
                assert event.value == utils.to_bytes(str(count))
                count += 1

    def test_watch_prev_kv(self, etcd):
        etcd.put("/doot/prev", "old")
        events, cancel = etcd.watch("/doot/prev", prev_kv=True)
        etcd.put("/doot/prev", "new")
        event = next(events)
        cancel()
        assert isinstance(event, etcd3.events.PutEvent)
        assert event.value == b"new"
        assert event.prev_value == b"old"
        assert "/doot/prev" in str(event)

    def test_watch_delete_event(self, etcd):
        etcd.put("/doot/del", "v")
        events, cancel = etcd.watch("/doot/del")
        etcd.delete("/doot/del")
        event = next(events)
        cancel()
        assert isinstance(event, etcd3.events.DeleteEvent)
        assert event.key == b"/doot/del"

    def test_watch_once(self, etcd):
        t = threading.Timer(0.5, etcd.put, args=("/doot/once", "1"))
        t.start()
        event = etcd.watch_once("/doot/once", timeout=5)
        t.join()
        assert event.value == b"1"

    def test_watch_once_on_compacted_revision(self, etcd):
        etcd.put("/doot/compacted", "1")
        _, meta = etcd.get("/doot/compacted")
        compact_revision = etcd.put("/doot/filler", "1").header.revision
        etcd.compact(compact_revision)

        with pytest.raises(etcd3.exceptions.RevisionCompactedError) as exc_info:
            etcd.watch_once(
                "/doot/compacted", timeout=5, start_revision=meta.mod_revision
            )
        assert exc_info.value.compacted_revision == compact_revision

    def test_refused_watch_create_raises(self, etcd):
        # etcd refuses a range whose end sorts before its start.
        with pytest.raises(etcd3.exceptions.WatchCanceledError):
            etcd.add_watch_callback("/b", lambda response: None, range_end="/a")

    def test_watch_once_timeout(self, etcd):
        with pytest.raises(etcd3.exceptions.WatchTimedOut):
            etcd.watch_once("/doot/never", timeout=0.5)

    def test_watch_prefix_once(self, etcd):
        t = threading.Timer(0.5, etcd.put, args=("/doot/pfx/a", "1"))
        t.start()
        event = etcd.watch_prefix_once("/doot/pfx/", timeout=5)
        t.join()
        assert event.key == b"/doot/pfx/a"

    def test_failing_callback_is_logged_and_watch_continues(self, etcd, caplog):
        seen = []

        def callback(response):
            seen.append(response)
            if len(seen) == 1:
                raise RuntimeError("boom")

        watch_id = etcd.add_watch_callback("/doot/cb", callback)
        try:
            etcd.put("/doot/cb", "1")
            etcd.put("/doot/cb", "2")
            deadline = time.time() + 5
            while len(seen) < 2 and time.time() < deadline:
                time.sleep(0.05)
        finally:
            etcd.cancel_watch(watch_id)
        assert len(seen) == 2
        assert "Watch callback failed" in caplog.text


class TestWatchCompaction:
    """A watch created on a revision etcd has already compacted away."""

    def _watcher(self, compacted_revision):
        def watch(request_iter, **kwargs):
            def responses():
                # The create request, answered with the compaction rejection.
                next(request_iter)
                yield etcdrpc.WatchResponse(
                    created=True, compact_revision=compacted_revision
                )
                # A real server leaves the stream open afterwards.
                for _ in request_iter:
                    pass

            return responses()

        watchstub = mock.Mock()
        watchstub.Watch.side_effect = watch
        # Without a timeout the condition wait is unbounded, so a missed
        # wake-up never resolves on its own.
        return etcd3.watch.Watcher(watchstub, timeout=None)

    def test_compacted_create_raises_instead_of_blocking(self):
        watcher = self._watcher(42)
        result = {}

        def add_callback():
            try:
                watcher.add_callback("/foo", lambda response: None)
            except Exception as exc:
                result["err"] = exc

        thread = threading.Thread(target=add_callback, daemon=True)
        thread.start()
        thread.join(timeout=5)

        try:
            assert not thread.is_alive()
            err = result.get("err")
            assert isinstance(err, etcd3.exceptions.RevisionCompactedError)
            assert err.compacted_revision == 42
        finally:
            watcher.close()


class TestWatchOnceErrors:
    """watch_once raises the error that ended the watch instead of returning it."""

    def _client(self, delivered):
        client = etcd3.client(host="127.0.0.1", port=1)

        def add_callback(key, callback, **kwargs):
            callback(delivered)
            return 1

        client.watcher = mock.Mock()
        client.watcher.add_callback.side_effect = add_callback
        return client

    def test_compacted_revision_is_raised(self):
        client = self._client(etcd3.exceptions.RevisionCompactedError(42))
        with pytest.raises(etcd3.exceptions.RevisionCompactedError) as exc_info:
            client.watch_once("/foo", timeout=1, start_revision=1)
        assert exc_info.value.compacted_revision == 42
        client.watcher.cancel.assert_called_once_with(1)

    def test_grpc_error_is_mapped(self):
        client = self._client(TestWatch.MockedException(grpc.StatusCode.UNAVAILABLE))
        with pytest.raises(etcd3.exceptions.ConnectionFailedError):
            client.watch_once_response("/foo", timeout=1)

    def test_closed_stream_is_raised(self):
        client = self._client(None)
        with pytest.raises(etcd3.exceptions.Etcd3Exception, match="watch ended"):
            client.watch_once("/foo", timeout=1)


class TestWatchCanceled:
    """etcd refusing a watch create, or ending a live watch, is reported."""

    def _watcher(self, responses_after_create):
        def watch(request_iter, **kwargs):
            def responses():
                next(request_iter)
                yield from responses_after_create
                for _ in request_iter:
                    pass

            return responses()

        watchstub = mock.Mock()
        watchstub.Watch.side_effect = watch
        return etcd3.watch.Watcher(watchstub, timeout=5)

    def test_refused_create_raises(self):
        watcher = self._watcher(
            [
                etcdrpc.WatchResponse(
                    created=True,
                    canceled=True,
                    watch_id=-1,
                    cancel_reason="etcdserver: invalid auth token",
                )
            ]
        )
        try:
            with pytest.raises(etcd3.exceptions.WatchCanceledError) as exc_info:
                watcher.add_callback("/foo", lambda response: None)
            assert exc_info.value.reason == "etcdserver: invalid auth token"
            assert watcher.is_idle()
        finally:
            watcher.close()

    def test_server_side_cancel_is_passed_to_the_callback(self):
        seen = []
        done = threading.Event()

        def callback(response):
            seen.append(response)
            done.set()

        watcher = self._watcher(
            [
                etcdrpc.WatchResponse(created=True, watch_id=3),
                etcdrpc.WatchResponse(
                    watch_id=3, canceled=True, cancel_reason="permission denied"
                ),
            ]
        )
        try:
            assert watcher.add_callback("/foo", callback) == 3
            assert done.wait(5)
            assert isinstance(seen[0], etcd3.exceptions.WatchCanceledError)
            assert seen[0].reason == "permission denied"
            assert watcher.is_idle()
        finally:
            watcher.close()
