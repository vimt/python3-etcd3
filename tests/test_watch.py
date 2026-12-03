"""
Tests for watch functionality.
"""

import gc
import os
import queue
import threading
import time
import types
from unittest import mock

import grpc
import pytest

import etcd3
import etcd3.etcdrpc as etcdrpc
import etcd3.exceptions
import etcd3.utils as utils
from etcd3.etcdrpc import kv_pb2
from etcd3.watch import WatchResponse
from tests.conftest import TestBase


class TestWatch(TestBase):
    class MockedException(grpc.RpcError):
        def __init__(self, code):
            self._code = code

        def code(self):
            return self._code

    def test_new_watch_error(self, etcd):
        # Trigger a failure while waiting on the new watch condition
        with mock.patch.object(etcd3.watch._Future, "wait", side_effect=ValueError):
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

        stub = mock.Mock()
        stub.Watch = slow_watch_mock
        foo_etcd.watcher._stream_factory = lambda: (stub, None, None)  # noqa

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

    def test_callback_can_add_a_watch(self, etcd):
        added = threading.Event()

        def callback(response):
            etcd.add_watch_callback("/doot/nested-2", lambda r: None)
            added.set()

        etcd.add_watch_callback("/doot/nested-1", callback)
        etcd.put("/doot/nested-1", "v")
        assert added.wait(5)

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
            watcher.add_callback("/foo", callback)
            assert done.wait(5)
            assert isinstance(seen[0], etcd3.exceptions.WatchCanceledError)
            assert seen[0].reason == "permission denied"
            assert watcher.is_idle()
        finally:
            watcher.close()


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details=""):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


class FakeStream:
    """One watch stream of FakeWatchServer; the test answers its requests."""

    def __init__(self, index, request_iter, on_request):
        self.index = index
        self.requests = []
        self._responses = queue.Queue()
        self._on_request = on_request
        self._request_iter = request_iter

    def start(self):
        threading.Thread(
            target=self._read, args=(self._request_iter,), daemon=True
        ).start()

    def _read(self, request_iter):
        for rq in request_iter:
            self.requests.append(rq)
            self._on_request(self, rq)

    def send(self, **fields):
        self._responses.put(etcdrpc.WatchResponse(**fields))

    def fail(self, code, details=""):
        self._responses.put(FakeRpcError(code, details))

    def cancel(self):
        self.fail(grpc.StatusCode.CANCELLED)

    def __iter__(self):
        while True:
            item = self._responses.get()
            if isinstance(item, Exception):
                raise item
            yield item


class FakeWatchServer:
    """Answers creates in order with increasing watch ids, per stream."""

    def __init__(self, refuse=None):
        self.streams = []
        self._next_id = 100
        # Called with (stream index, create request); returns a cancel reason
        # to refuse the create, or None.
        self._refuse = refuse

    def Watch(self, request_iter, **kwargs):
        stream = FakeStream(len(self.streams), request_iter, self._answer)
        self.streams.append(stream)
        stream.start()
        return stream

    def _answer(self, stream, rq):
        if not rq.HasField("create_request"):
            return
        reason = self._refuse(stream.index, rq.create_request) if self._refuse else None
        if reason is not None:
            stream.send(created=True, canceled=True, watch_id=-1, cancel_reason=reason)
            return
        self._next_id += 1
        stream.send(
            created=True,
            watch_id=self._next_id,
            header=etcdrpc.ResponseHeader(revision=9),
        )

    def event(self, stream_index, watch_id, value, revision):
        kv = kv_pb2.KeyValue(key=b"/foo", value=value, mod_revision=revision)
        self.streams[stream_index].send(
            watch_id=watch_id,
            header=etcdrpc.ResponseHeader(revision=revision),
            events=[kv_pb2.Event(type=kv_pb2.Event.PUT, kv=kv)],
        )

    def wait_streams(self, count, timeout=5):
        deadline = time.time() + timeout
        while len(self.streams) < count:
            assert time.time() < deadline, f"no stream #{count}"
            time.sleep(0.01)

    def wait_requests(self, stream_index, count, timeout=5):
        deadline = time.time() + timeout
        while len(self.streams[stream_index].requests) < count:
            assert time.time() < deadline, "request not received"
            time.sleep(0.01)
        return self.streams[stream_index].requests


class Recorder:
    def __init__(self):
        self.values = []
        self.errors = []
        self.cond = threading.Condition()

    def __call__(self, response):
        with self.cond:
            if isinstance(response, WatchResponse):
                self.values.extend(e.value for e in response.events)
            else:
                self.errors.append(response)
            self.cond.notify_all()

    def wait(self, predicate, timeout=5):
        with self.cond:
            assert self.cond.wait_for(predicate, timeout), (self.values, self.errors)


class TestWatchReconnect:
    """A broken watch stream is reopened and its watches resumed."""

    def _watcher(self, server, **kwargs):
        return etcd3.watch.Watcher(
            server,
            timeout=5,
            stream_factory=lambda: (server, None, None),
            **kwargs,
        )

    def test_resumes_after_the_last_delivered_revision(self):
        server = FakeWatchServer()
        watcher = self._watcher(server)
        recorder = Recorder()
        try:
            watch_id = watcher.add_callback("/foo", recorder, start_revision=3)
            server.event(0, 101, b"a", revision=5)
            recorder.wait(lambda: recorder.values == [b"a"])

            server.streams[0].fail(grpc.StatusCode.UNAVAILABLE)
            server.wait_streams(2)
            resume = server.wait_requests(1, 1)[0].create_request
            assert resume.key == b"/foo"
            assert resume.start_revision == 6

            server.event(1, 102, b"b", revision=6)
            recorder.wait(lambda: recorder.values == [b"a", b"b"])
            assert recorder.errors == []

            # The id handed out first still cancels the resumed watch.
            watcher.cancel(watch_id)
            cancel = server.wait_requests(1, 2)[1].cancel_request
            assert cancel.watch_id == 102
        finally:
            watcher.close()

    def test_watch_from_now_resumes_at_its_creation_revision(self):
        server = FakeWatchServer()
        watcher = self._watcher(server)
        try:
            watcher.add_callback("/foo", Recorder())
            server.streams[0].fail(grpc.StatusCode.UNAVAILABLE)
            server.wait_streams(2)
            # Created at revision 9: etcd 3.6 reads it after registering the
            # watch, so the event at 9 itself may not have been delivered yet.
            assert server.wait_requests(1, 1)[0].create_request.start_revision == 9
        finally:
            watcher.close()

    def test_unanswered_create_is_sent_again(self):
        class LosesFirstStream(FakeWatchServer):
            def _answer(self, stream, rq):
                if stream.index == 0:
                    # The stream breaks before etcd answers the create.
                    stream.fail(grpc.StatusCode.UNAVAILABLE)
                    return
                super()._answer(stream, rq)

        server = LosesFirstStream()
        watcher = self._watcher(server)
        try:
            assert isinstance(watcher.add_callback("/foo", Recorder()), int)
            assert len(server.streams) == 2
            assert server.streams[1].requests[0].create_request.key == b"/foo"
        finally:
            watcher.close()

    def test_non_retryable_error_ends_the_watches(self):
        server = FakeWatchServer()
        watcher = self._watcher(server)
        recorder = Recorder()
        try:
            watcher.add_callback("/foo", recorder)
            server.streams[0].fail(grpc.StatusCode.PERMISSION_DENIED)
            recorder.wait(lambda: recorder.errors)
            assert recorder.errors[0].code() == grpc.StatusCode.PERMISSION_DENIED
            time.sleep(0.3)
            assert len(server.streams) == 1
        finally:
            watcher.close()

    def test_reconnect_can_be_disabled(self):
        server = FakeWatchServer()
        watcher = self._watcher(server, reconnect=False)
        recorder = Recorder()
        try:
            watcher.add_callback("/foo", recorder)
            server.streams[0].fail(grpc.StatusCode.UNAVAILABLE)
            recorder.wait(lambda: recorder.errors)
            assert recorder.errors[0].code() == grpc.StatusCode.UNAVAILABLE
            assert len(server.streams) == 1
        finally:
            watcher.close()

    def test_compaction_while_disconnected_ends_the_watch(self):
        server = FakeWatchServer()
        watcher = self._watcher(server)
        recorder = Recorder()
        try:
            watcher.add_callback("/foo", recorder, start_revision=3)
            server.streams[0].fail(grpc.StatusCode.UNAVAILABLE)
            server.wait_streams(2)
            server.wait_requests(1, 1)
            # etcd 3.5 creates the watch, then cancels it as compacted.
            server.streams[1].send(watch_id=102, canceled=True, compact_revision=50)
            recorder.wait(lambda: recorder.errors)
            err = recorder.errors[0]
            assert isinstance(err, etcd3.exceptions.RevisionCompactedError)
            assert err.compacted_revision == 50
            assert watcher.is_idle()
        finally:
            watcher.close()

    def test_refused_token_on_resume_gets_a_new_token(self):
        tokens = []

        def refuse(stream_index, create):
            if stream_index == 1:
                return "rpc error: code = Unauthenticated desc = " + (
                    "etcdserver: invalid auth token"
                )
            return None

        server = FakeWatchServer(refuse=refuse)
        watcher = self._watcher(server, renew_token=lambda: tokens.append(1) or True)
        recorder = Recorder()
        try:
            watcher.add_callback("/foo", recorder)
            server.streams[0].fail(grpc.StatusCode.UNAVAILABLE)
            server.wait_streams(3)
            server.wait_requests(2, 1)
            assert tokens == [1]
            server.event(2, 102, b"v", revision=12)
            recorder.wait(lambda: recorder.values == [b"v"])
            assert recorder.errors == []
        finally:
            watcher.close()

    def test_close_while_reconnecting_ends_the_watches(self):
        class DownServer(FakeWatchServer):
            def Watch(self, request_iter, **kwargs):
                if self.streams:
                    raise FakeRpcError(grpc.StatusCode.UNAVAILABLE, "down")
                return super().Watch(request_iter, **kwargs)

        server = DownServer()
        watcher = self._watcher(server)
        recorder = Recorder()
        watcher.add_callback("/foo", recorder)
        loop = watcher._loop
        server.streams[0].fail(grpc.StatusCode.UNAVAILABLE)
        time.sleep(0.5)
        watcher.close()
        recorder.wait(lambda: recorder.errors == [None])
        loop.join(timeout=5)
        assert not loop.is_alive()


class FakeStreamHandle:
    def __init__(self):
        self.requests = []
        self.closed = False

    def send(self, request):
        self.requests.append(request)

    def close(self):
        self.closed = True


class FakeDriver:
    """Records what a _WatchState asks of its driver."""

    def __init__(self):
        self.streams = []
        self.dispatched = []
        self.renewals = 0

    def open_stream(self, generation):
        self.streams.append(FakeStreamHandle())
        return self.streams[-1]

    def dispatch(self, watch, arg):
        self.dispatched.append(arg)

    def renew_token(self):
        self.renewals += 1

    def stream_error(self, err):
        pass


class TestWatchStateMachine:
    """Drive the state machine directly: no threads, fully deterministic."""

    def _state(self, renew_token=None):
        settings = types.SimpleNamespace(
            reconnect=True,
            max_backoff=5.0,
            _cancelled_ids=set(),
            _renew_token=renew_token,
        )
        driver = FakeDriver()
        return etcd3.watch._WatchState(driver, settings), driver

    def _sent(self, driver):
        requests, driver.streams[-1].requests = driver.streams[-1].requests, []
        return requests

    def _add(self, state, start_revision=0):
        watch = etcd3.watch._Watch(
            len(state._watches) + 100,
            etcdrpc.WatchCreateRequest(key=b"/foo", start_revision=start_revision),
            lambda arg: None,
        )
        future = etcd3.watch._Future()
        state.on_add(watch, future)
        return watch, future

    def _created(self, state, server_id, revision=9):
        state.on_response(
            state._stream.generation,
            etcdrpc.WatchResponse(
                created=True,
                watch_id=server_id,
                header=etcdrpc.ResponseHeader(revision=revision),
            ),
        )

    def _end(self, state, err):
        state.on_end(state._stream.generation, err)

    EXPIRED = (grpc.StatusCode.UNAUTHENTICATED, "etcdserver: invalid auth token")

    def test_restart_during_the_backoff_drops_the_pending_reconnect(self):
        state, driver = self._state()
        self._add(state)
        self._created(state, 1)
        self._end(state, FakeRpcError(grpc.StatusCode.UNAVAILABLE))
        assert state._stream is None and state.reconnect_at is not None

        state.on_restart()

        # The timer would otherwise open a second stream over this one.
        assert state._stream is not None and state.reconnect_at is None

    def test_expired_token_is_renewed_then_the_watches_resumed(self):
        state, driver = self._state(renew_token=object())
        self._add(state)
        self._created(state, 1)

        self._end(state, FakeRpcError(*self.EXPIRED))
        assert driver.renewals == 1 and state._stream is None
        # A watch added meanwhile waits for the new token.
        self._add(state)
        assert len(driver.streams) == 1

        state.on_renewed(True)
        assert len(driver.streams) == 2
        assert self._sent(driver)[0].create_request.start_revision == 9

    def test_a_failed_renewal_ends_the_watches(self):
        state, driver = self._state(renew_token=object())
        self._add(state)
        self._created(state, 1)
        watch, future = self._add(state)
        expired = FakeRpcError(*self.EXPIRED)

        self._end(state, expired)
        state.on_renewed(False)

        assert driver.dispatched == [expired]
        assert future.wait(0) and future.err is expired
        assert state._watches == {} and len(driver.streams) == 1

    def test_a_given_up_renewal_does_not_stop_a_later_one(self):
        state, driver = self._state(renew_token=object())
        self._add(state)
        self._created(state, 1)
        expired = FakeRpcError(*self.EXPIRED)

        self._end(state, expired)
        state.on_renewed(True)
        # The new token is refused too: give up rather than loop.
        self._end(state, expired)
        assert driver.renewals == 1
        assert state._watches == {} and driver.dispatched == [expired]

        # A later, independent watch still gets its token renewed.
        self._add(state)
        self._end(state, expired)
        assert driver.renewals == 2

    def test_refused_create_is_sent_again_with_a_new_token(self):
        state, driver = self._state(renew_token=object())
        watch, future = self._add(state)
        state.on_response(
            state._stream.generation,
            etcdrpc.WatchResponse(
                created=True,
                canceled=True,
                watch_id=-1,
                cancel_reason="etcdserver: invalid auth token",
            ),
        )
        assert driver.renewals == 1 and not future.wait(0)

        state.on_renewed(True)
        assert self._sent(driver)[0].create_request.key == b"/foo"
        self._created(state, 2)
        assert future.wait(0) and future.value == watch.id

    def test_events_of_a_replaced_stream_are_ignored(self):
        state, driver = self._state()
        watch, future = self._add(state)
        self._created(state, 1)
        old = state._stream.generation

        state.on_restart()
        kv = kv_pb2.KeyValue(key=b"/foo", value=b"late", mod_revision=20)
        state.on_response(
            old, etcdrpc.WatchResponse(watch_id=1, events=[kv_pb2.Event(kv=kv)])
        )
        state.on_end(old, FakeRpcError(grpc.StatusCode.UNAVAILABLE))

        assert driver.dispatched == []
        assert state._stream is not None and state._stream.generation == old + 1
        assert state.reconnect_at is None
        # The watch is re-created on the new stream from where it stood (its
        # creation revision: the late event of the old stream was dropped).
        assert self._sent(driver)[0].create_request.start_revision == 9

    def test_create_answered_after_the_caller_gave_up_is_cancelled(self):
        state, driver = self._state()
        watch, future = self._add(state)
        self._sent(driver)
        state.on_abandon(watch)
        self._created(state, 5)

        assert [rq.cancel_request.watch_id for rq in self._sent(driver)] == [5]
        assert watch.id not in state._watches

    def test_cancel_while_reconnecting_does_not_resume_the_watch(self):
        state, driver = self._state()
        watch, future = self._add(state)
        self._created(state, 1)
        self._end(state, FakeRpcError(grpc.StatusCode.UNAVAILABLE))
        assert state._stream is None and state.reconnect_at is not None

        state.on_cancel(watch.id)
        state.on_timer()

        assert self._sent(driver) == []

    def test_cancel_before_the_resume_is_answered(self):
        state, driver = self._state()
        watch, future = self._add(state)
        self._created(state, 1)
        state.on_restart()
        self._sent(driver)
        state.on_cancel(watch.id)
        self._created(state, 2)

        assert [rq.cancel_request.watch_id for rq in self._sent(driver)] == [2]
        assert state._watches == {}

    def test_unanswered_create_waits_for_the_next_stream(self):
        state, driver = self._state()
        watch, future = self._add(state)
        self._end(state, FakeRpcError(grpc.StatusCode.UNAVAILABLE))
        assert not future.wait(0)

        state.on_timer()
        assert self._sent(driver)[0].create_request.key == b"/foo"
        self._created(state, 3)
        assert future.wait(0) and future.value == watch.id


class ModelEtcd(FakeWatchServer):
    """Keeps every event and serves watches from any revision, like etcd."""

    def __init__(self):
        super().__init__()
        self.lock = threading.Lock()
        self.revision = 1
        self.log = []  # (revision, value)
        # stream index -> {server watch id: next revision to send}
        self.live = {}

    def _answer(self, stream, rq):
        if rq.HasField("cancel_request"):
            with self.lock:
                self.live.get(stream.index, {}).pop(rq.cancel_request.watch_id, None)
            return
        create = rq.create_request
        with self.lock:
            self._next_id += 1
            watch_id = self._next_id
            start = create.start_revision or self.revision + 1
            stream.send(
                created=True,
                watch_id=watch_id,
                header=etcdrpc.ResponseHeader(revision=self.revision),
            )
            for revision, value in self.log:
                if revision >= start:
                    self._send_event(stream, watch_id, revision, value)
            self.live.setdefault(stream.index, {})[watch_id] = True

    def _send_event(self, stream, watch_id, revision, value):
        kv = kv_pb2.KeyValue(key=b"/foo", value=value, mod_revision=revision)
        stream.send(
            watch_id=watch_id,
            header=etcdrpc.ResponseHeader(revision=revision),
            events=[kv_pb2.Event(type=kv_pb2.Event.PUT, kv=kv)],
        )

    def put(self, value):
        with self.lock:
            self.revision += 1
            self.log.append((self.revision, value))
            for index, watches in self.live.items():
                for watch_id in watches:
                    self._send_event(
                        self.streams[index], watch_id, self.revision, value
                    )

    def wait_live(self, watches, timeout=5):
        """Wait until the current stream carries `watches` watches."""
        deadline = time.time() + timeout
        while True:
            with self.lock:
                if (
                    self.streams
                    and len(self.live.get(len(self.streams) - 1, {})) == watches
                ):
                    return
            assert time.time() < deadline, "watches not resumed"
            time.sleep(0.005)

    def break_stream(self):
        """Break the current stream; False if it is already broken."""
        with self.lock:
            stream = self.streams[-1]
            if self.live.pop(stream.index, None) is None:
                return False
        stream.fail(grpc.StatusCode.UNAVAILABLE)
        return True


class TestWatchResumeStress:
    def test_random_disconnects_lose_and_repeat_nothing(self):
        import random

        rng = random.Random(int(os.environ.get("WATCH_STRESS_SEED", "1234")))
        server = ModelEtcd()
        watcher = etcd3.watch.Watcher(
            server,
            timeout=5,
            stream_factory=lambda: (server, None, None),
            max_backoff=0.05,
        )
        from_start, from_now = Recorder(), Recorder()
        try:
            watcher.add_callback("/foo", from_start, start_revision=1)
            server.put(b"0")
            watcher.add_callback("/foo", from_now)
            expected = [b"0"]

            def put(count):
                for _ in range(count):
                    value = str(len(expected)).encode()
                    server.put(value)
                    expected.append(value)

            for _ in range(15):
                server.wait_live(watches=2)
                put(rng.randint(1, 20))
                assert server.break_stream()
                # Keep writing while disconnected: the resume must catch up.
                put(rng.randint(0, 10))
                time.sleep(rng.random() * 0.05)
            server.wait_live(watches=2)
            put(5)

            from_start.wait(lambda: len(from_start.values) >= len(expected), timeout=20)
            from_now.wait(lambda: len(from_now.values) >= len(expected) - 1, timeout=20)
            time.sleep(0.2)
            assert from_start.values == expected
            assert from_now.values == expected[1:]
            assert from_start.errors == [] and from_now.errors == []
            assert len(server.streams) == 16
        finally:
            watcher.close()


class TestWatchCallbacks:
    def test_callback_can_add_a_watch(self):
        # kragniz/python-etcd3#187: this used to deadlock.
        server = FakeWatchServer()
        watcher = etcd3.watch.Watcher(
            server, timeout=5, stream_factory=lambda: (server, None, None)
        )
        added = []

        def callback(response):
            added.append(watcher.add_callback("/bar", lambda r: None))

        try:
            watcher.add_callback("/foo", callback)
            server.event(0, 101, b"v", revision=10)
            deadline = time.time() + 5
            while not added and time.time() < deadline:
                time.sleep(0.01)
            assert len(added) == 1
        finally:
            watcher.close()

    def test_refused_token_on_a_new_create_is_renewed_and_retried(self):
        def refuse(stream_index, create):
            if stream_index == 0 and create.key == b"/second":
                return "rpc error: code = Unauthenticated desc = " + (
                    "etcdserver: invalid auth token"
                )
            return None

        server = FakeWatchServer(refuse=refuse)
        renewed = []
        watcher = etcd3.watch.Watcher(
            server,
            timeout=5,
            stream_factory=lambda: (server, None, None),
            renew_token=lambda: renewed.append(1) or True,
        )
        first = Recorder()
        try:
            watcher.add_callback("/first", first)
            assert isinstance(watcher.add_callback("/second", Recorder()), int)
            assert renewed == [1]
            assert len(server.streams) == 2
            # The first watch moved to the new stream with it.
            keys = [rq.create_request.key for rq in server.streams[1].requests]
            assert keys == [b"/first", b"/second"]
            assert first.errors == []
        finally:
            watcher.close()

    def test_a_fresh_token_refused_again_is_raised(self):
        def refuse(stream_index, create):
            return "rpc error: code = Unauthenticated desc = " + (
                "etcdserver: invalid auth token"
            )

        server = FakeWatchServer(refuse=refuse)
        watcher = etcd3.watch.Watcher(
            server,
            timeout=5,
            stream_factory=lambda: (server, None, None),
            renew_token=lambda: True,
        )
        try:
            with pytest.raises(etcd3.exceptions.WatchCanceledError):
                watcher.add_callback("/foo", Recorder())
            assert len(server.streams) == 2
        finally:
            watcher.close()


class TestDroppedWatchIterator(TestBase):
    """An iterator dropped without cancel() must not leave its watch open."""

    def _wait_idle(self, etcd):
        gc.collect()
        deadline = time.monotonic() + 5
        while not etcd.watcher.is_idle():
            assert time.monotonic() < deadline, "the dropped watch is still open"
            time.sleep(0.05)

    def test_dropped_unstarted_iterator_cancels_its_watch(self, etcd):
        events, cancel = etcd.watch("/doot/dropped")
        assert not etcd.watcher.is_idle()
        del events, cancel
        self._wait_idle(etcd)

    def test_dropped_iterator_cancels_its_watch(self, etcd):
        def watch_once():
            events, _ = etcd.watch("/doot/dropped")
            etcd.put("/doot/dropped", "v")
            assert next(events).value == b"v"

        for _ in range(3):
            watch_once()
        self._wait_idle(etcd)

    def test_cancelled_then_dropped_iterator(self, etcd):
        events, cancel = etcd.watch("/doot/dropped")
        cancel()
        assert list(events) == []
        del events
        cancel()  # a second cancel is harmless
        self._wait_idle(etcd)


class TestWatcherCloseRace:
    def test_add_racing_close_does_not_wait_forever(self):
        server = FakeWatchServer()
        watcher = etcd3.watch.Watcher(
            server, timeout=None, stream_factory=lambda: (server, None, None)
        )
        real_post = etcd3.watch._WatchLoop.post
        closer = []

        def post(loop, kind, *args):
            if kind == "add" and not closer:
                # close() runs on another thread right as the add is posted.
                closer.append(threading.Thread(target=watcher.close))
                closer[0].start()
                closer[0].join(0.2)
            real_post(loop, kind, *args)

        result = {}

        def add():
            try:
                result["id"] = watcher.add_callback("/foo", lambda _: None)
            except Exception as err:
                result["err"] = err

        with mock.patch.object(etcd3.watch._WatchLoop, "post", post):
            thread = threading.Thread(target=add, daemon=True)
            thread.start()
            thread.join(5)
        assert not thread.is_alive(), "add_callback() is stuck on a closed loop"
        closer[0].join(5)
        # The add either made it before the close, which then ended it, or
        # went to a new loop.
        assert "id" in result or isinstance(
            result["err"], etcd3.exceptions.WatchCanceledError
        )
        watcher.close()

    def test_is_idle_racing_close_does_not_wait_forever(self):
        server = FakeWatchServer()
        watcher = etcd3.watch.Watcher(
            server, timeout=5, stream_factory=lambda: (server, None, None)
        )
        watcher.add_callback("/foo", lambda _: None)
        real_post = etcd3.watch._WatchLoop.post
        closer = []

        def post(loop, kind, *args):
            if kind == "idle" and not closer:
                closer.append(threading.Thread(target=watcher.close))
                closer[0].start()
                closer[0].join(0.2)
            real_post(loop, kind, *args)

        result = {}
        with mock.patch.object(etcd3.watch._WatchLoop, "post", post):
            thread = threading.Thread(
                target=lambda: result.setdefault("idle", watcher.is_idle()),
                daemon=True,
            )
            thread.start()
            thread.join(5)
        assert not thread.is_alive(), "is_idle() is stuck on a closed loop"
        closer[0].join(5)


class TestWatchCallbackEdges:
    def _watcher(self, server):
        return etcd3.watch.Watcher(
            server, timeout=5, stream_factory=lambda: (server, None, None)
        )

    def test_responses_queued_before_a_cancel_are_dropped(self):
        server = FakeWatchServer()
        watcher = self._watcher(server)
        started, release = threading.Event(), threading.Event()
        seen = []

        def slow_callback(response):
            seen.append(response)
            started.set()
            release.wait(5)

        try:
            watch_id = watcher.add_callback("/foo", slow_callback, start_revision=1)
            server.event(0, 101, b"a", revision=2)
            assert started.wait(5)
            server.event(0, 101, b"b", revision=3)
            # "b" waits in the dispatcher's queue behind the slow callback.
            dispatcher = watcher._loop._dispatcher
            deadline = time.monotonic() + 5
            while dispatcher._queue.qsize() < 1:
                assert time.monotonic() < deadline
                time.sleep(0.01)
            watcher.cancel(watch_id)
            assert watcher.is_idle()
            release.set()
            time.sleep(0.2)
            assert [r.events[0].value for r in seen] == [b"a"]
        finally:
            release.set()
            watcher.close()

    def test_an_interrupted_add_is_cancelled_on_the_server(self):
        server = FakeWatchServer()
        watcher = self._watcher(server)
        real_wait = etcd3.watch._Future.wait
        interrupted = []

        def wait(future, timeout):
            if not interrupted:
                interrupted.append(True)
                raise KeyboardInterrupt
            return real_wait(future, timeout)

        try:
            with mock.patch.object(etcd3.watch._Future, "wait", wait):
                with pytest.raises(KeyboardInterrupt):
                    watcher.add_callback("/foo", lambda _: None)
            server.wait_streams(1)
            requests = server.wait_requests(0, 2)
            assert requests[1].cancel_request.watch_id == 101
            assert watcher.is_idle()
        finally:
            watcher.close()


class TestOneCreateInFlight:
    """A created response is matched to its create by order only, so the
    next create waits for the answer to the one before (grpc-proxy may
    answer out of order)."""

    def test_the_next_create_waits_for_the_answer(self):
        sm = TestWatchStateMachine()
        state, driver = sm._state()
        first, _ = sm._add(state)
        second, _ = sm._add(state)
        assert [rq.create_request.key for rq in sm._sent(driver)] == [b"/foo"]

        sm._created(state, 1)

        assert len(sm._sent(driver)) == 1
        sm._created(state, 2)
        assert state._watches.keys() == {first.id, second.id}
        assert first.server_id == 1 and second.server_id == 2

    def test_resumes_go_one_at_a_time(self):
        sm = TestWatchStateMachine()
        state, driver = sm._state()
        for server_id in (1, 2, 3):
            sm._add(state)
            sm._created(state, server_id)
        sm._sent(driver)

        state.on_restart()

        assert len(sm._sent(driver)) == 1
        for server_id in (11, 12):
            sm._created(state, server_id)
            assert len(sm._sent(driver)) == 1
        sm._created(state, 13)
        assert sm._sent(driver) == []
        assert sorted(w.server_id for w in state._watches.values()) == [11, 12, 13]


class TestWatchCancelFromCallback:
    def test_no_response_after_a_callback_cancels_its_watch(self):
        for _ in range(20):
            server = FakeWatchServer()
            watcher = etcd3.watch.Watcher(
                server,
                timeout=5,
                stream_factory=lambda server=server: (server, None, None),
            )
            seen = []
            ids = []

            def callback(response, seen=seen, ids=ids, watcher=watcher):
                seen.append(response)
                watcher.cancel(ids[0])

            try:
                ids.append(watcher.add_callback("/foo", callback, start_revision=1))
                server.event(0, 101, b"a", revision=2)
                server.event(0, 101, b"b", revision=3)
                deadline = time.monotonic() + 5
                while not seen:
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
                assert watcher.is_idle()
                time.sleep(0.05)
                assert [r.events[0].value for r in seen] == [b"a"]
            finally:
                watcher.close()


class TestDroppedIteratorFinalizer:
    def test_collected_while_the_watcher_lock_is_held(self):
        server = FakeWatchServer()
        client = etcd3.client(host="127.0.0.1", port=1)
        client.watcher = etcd3.watch.Watcher(
            server, timeout=5, stream_factory=lambda: (server, None, None)
        )
        holder = {}
        holder["events"], _ = client.watch_response("/foo", start_revision=1)
        done = threading.Event()

        def collect_under_the_lock():
            # A collection can run on a thread holding the watcher's lock.
            with client.watcher._life:
                holder.clear()  # the finalizer runs here
                gc.collect()
            done.set()

        thread = threading.Thread(target=collect_under_the_lock, daemon=True)
        thread.start()
        try:
            assert done.wait(5), "the finalizer deadlocked on the watcher lock"
            deadline = time.monotonic() + 5
            while not client.watcher.is_idle():
                assert time.monotonic() < deadline
                time.sleep(0.01)
        finally:
            client.watcher.close()
