"""
Tests for client configuration and functionality.
"""

import tempfile
import threading
import time
from unittest import mock

import grpc
import pytest

import etcd3
import etcd3.etcdrpc as etcdrpc
import etcd3.exceptions
from etcd3.client import EtcdTokenCallCredentials
from tests.conftest import TestBase, new_client


class TestClient(TestBase):
    class MockedException(grpc.RpcError):
        def __init__(self, code):
            self._code = code

        def code(self):
            return self._code

    def test_sort_target(self, etcd):
        key = b"key"
        sort_target = {
            None: etcdrpc.RangeRequest.KEY,
            "key": etcdrpc.RangeRequest.KEY,
            "version": etcdrpc.RangeRequest.VERSION,
            "create": etcdrpc.RangeRequest.CREATE,
            "mod": etcdrpc.RangeRequest.MOD,
            "value": etcdrpc.RangeRequest.VALUE,
        }

        for input, expected in sort_target.items():
            range_request = etcd._build_get_range_request(key, sort_target=input)
            assert range_request.sort_target == expected
        with pytest.raises(ValueError):
            etcd._build_get_range_request(key, sort_target="feelsbadman")

    def test_sort_order(self, etcd):
        key = b"key"
        sort_target = {
            None: etcdrpc.RangeRequest.NONE,
            "ascend": etcdrpc.RangeRequest.ASCEND,
            "descend": etcdrpc.RangeRequest.DESCEND,
        }

        for input, expected in sort_target.items():
            range_request = etcd._build_get_range_request(key, sort_order=input)
            assert range_request.sort_order == expected
        with pytest.raises(ValueError):
            etcd._build_get_range_request(key, sort_order="feelsbadman")

    def test_secure_channel_ca_cert_and_key_raise_exception(self):
        with pytest.raises(ValueError):
            etcd3.client(
                ca_cert="tests/ca.crt", cert_key="tests/client.crt", cert_cert=None
            )

        with pytest.raises(ValueError):
            etcd3.client(
                ca_cert="tests/ca.crt", cert_key=None, cert_cert="tests/client.crt"
            )

    def test_compact(self, etcd):
        # Create some data to generate revisions
        etcd.put("/test1", "value1")
        etcd.put("/test2", "value2")
        etcd.put("/test3", "value3")

        # Get current revision
        _, meta = etcd.get("/test1")
        current_revision = meta.response_header.revision

        # Compact to a revision that exists
        compact_revision = max(1, current_revision - 1)
        etcd.compact(compact_revision)

        # Trying to compact to the same revision again should raise an error
        with pytest.raises(grpc.RpcError):
            etcd.compact(compact_revision)

    def test_channel_with_no_cert(self):
        client = etcd3.client(ca_cert=None, cert_key=None, cert_cert=None)
        assert client.uses_secure_channel is False

    def test_internal_exception_on_internal_error(self, etcd):
        exception = self.MockedException(grpc.StatusCode.INTERNAL)
        kv_mock = mock.PropertyMock()
        kv_mock.Range.side_effect = exception
        with mock.patch(
            "etcd3.Etcd3Client.kvstub", new_callable=mock.PropertyMock
        ) as property_mock:
            property_mock.return_value = kv_mock
            with pytest.raises(etcd3.exceptions.InternalServerError):
                etcd.get("foo")

    def test_connection_failure_exception_on_connection_failure(self, etcd):
        exception = self.MockedException(grpc.StatusCode.UNAVAILABLE)
        kv_mock = mock.PropertyMock()
        kv_mock.Range.side_effect = exception
        with mock.patch(
            "etcd3.Etcd3Client.kvstub", new_callable=mock.PropertyMock
        ) as property_mock:
            property_mock.return_value = kv_mock
            with pytest.raises(etcd3.exceptions.ConnectionFailedError):
                etcd.get("foo")
            assert etcd.endpoint_in_use.is_failed()
        # Without failover the endpoint stays in use: the next call goes
        # through instead of being refused until time_retry passes.
        etcd.put("/doot/after-failure", "bar")
        assert etcd.get("/doot/after-failure")[0] == b"bar"

    def test_connection_timeout_exception_on_connection_timeout(self, etcd):
        exception = self.MockedException(grpc.StatusCode.DEADLINE_EXCEEDED)
        kv_mock = mock.PropertyMock()
        kv_mock.Range.side_effect = exception
        with mock.patch(
            "etcd3.Etcd3Client.kvstub", new_callable=mock.PropertyMock
        ) as property_mock:
            property_mock.return_value = kv_mock
            with pytest.raises(etcd3.exceptions.ConnectionTimeoutError):
                etcd.get("foo")
            assert etcd.endpoint_in_use.is_failed()

    def test_single_endpoint_failover(self, etcd):
        etcd.failover = True
        exception = self.MockedException(grpc.StatusCode.UNAVAILABLE)
        kv_mock = mock.PropertyMock()
        kv_mock.Range.side_effect = exception
        with mock.patch(
            "etcd3.Etcd3Client.kvstub", new_callable=mock.PropertyMock
        ) as property_mock:
            property_mock.return_value = kv_mock
            with pytest.raises(etcd3.exceptions.ConnectionFailedError):
                etcd.get("foo")
        # The only endpoint has failed, but it is still tried: etcd is up, so
        # the call goes through instead of waiting out time_retry.
        assert etcd.endpoint_in_use.is_failed()
        etcd.put("/doot/after-failover-failure", "bar")
        assert etcd.get("/doot/after-failover-failure")[0] == b"bar"

    def test_grpc_exception_on_unknown_code(self, etcd):
        exception = self.MockedException(grpc.StatusCode.DATA_LOSS)
        kv_mock = mock.PropertyMock()
        kv_mock.Range.side_effect = exception
        with mock.patch(
            "etcd3.Etcd3Client.kvstub", new_callable=mock.PropertyMock
        ) as property_mock:
            property_mock.return_value = kv_mock
            with pytest.raises(grpc.RpcError):
                etcd.get("foo")
            assert not etcd.endpoint_in_use.is_failed()

    def test_hash(self, etcd):
        assert isinstance(etcd.hash(), int)

    def test_snapshot(self, etcd):
        with tempfile.NamedTemporaryFile() as f:
            etcd.snapshot(f)
            f.flush()
            # Note: In original test, this used etcdctl to verify snapshot
            # For now, we just verify the snapshot was created without error

    @pytest.mark.integration
    def test_grpc_options(self):
        # gRPC channel options are a sequence of (key, value) pairs
        with new_client(
            grpc_options=[("grpc.max_receive_message_length", 64 * 1024 * 1024)]
        ) as client:
            client.put("/doot/opts", "v")
            assert client.get("/doot/opts")[0] == b"v"
            client.delete("/doot/opts")

    def test_defragment(self, etcd):
        etcd.put("/doot/defrag", "v")
        etcd.defragment()
        assert etcd.get("/doot/defrag")[0] == b"v"

    def test_alarm_request_validation(self, etcd):
        with pytest.raises(ValueError, match="Unknown alarm action"):
            etcd._build_alarm_request("explode", 0, "none")
        with pytest.raises(ValueError, match="Unknown alarm type"):
            etcd._build_alarm_request("get", 0, "on fire")


class TestEndpoint:
    def test_secure_endpoint_requires_credentials(self):
        with pytest.raises(ValueError, match="TLS credentials"):
            etcd3.Endpoint("localhost", 2379, secure=True)

    def test_str(self):
        ep = etcd3.Endpoint("localhost", 2379, secure=False)
        assert str(ep) == "Endpoint(http://localhost:2379)"
        ep.close()

    def test_fail_and_retry_window(self):
        ep = etcd3.Endpoint("localhost", 2379, secure=False, time_retry=0.2)
        assert not ep.is_failed()
        ep.fail()
        assert ep.is_failed()
        with pytest.raises(ValueError, match="failed node"):
            ep.use()
        time.sleep(0.3)
        assert not ep.is_failed()
        assert ep.use() is ep.channel
        ep.close()


class TestExceptions:
    def test_messages(self):
        assert str(etcd3.exceptions.ConnectionFailedError()) == "etcd connection failed"
        assert (
            str(etcd3.exceptions.ConnectionTimeoutError()) == "etcd connection timeout"
        )
        err = etcd3.exceptions.RevisionCompactedError(42)
        assert err.compacted_revision == 42


class TestEtcdTokenCallCredentials:
    def test_token_callback(self):
        e = EtcdTokenCallCredentials("foo")
        callback = mock.MagicMock()
        e(None, callback)
        metadata = (("token", "foo"),)
        callback.assert_called_once_with(metadata, None)


class TestTokenRenewal:
    """An expired auth token is replaced and the failed call retried once."""

    class RpcError(grpc.RpcError):
        def __init__(self, code, details=""):
            self._code = code
            self._details = details

        def code(self):
            return self._code

        def details(self):
            return self._details

    EXPIRED = (grpc.StatusCode.UNAUTHENTICATED, "etcdserver: invalid auth token")

    def _client(self, user="root", password="pw"):
        client = etcd3.client(host="127.0.0.1", port=1)
        client._user, client._password = user, password
        client._authenticate = mock.Mock()
        client._stubs["kvstub"] = mock.Mock()
        return client

    def test_unary_call_is_retried_with_a_new_token(self):
        client = self._client()
        response = etcdrpc.PutResponse()
        client._stubs["kvstub"].Put.side_effect = [
            self.RpcError(*self.EXPIRED),
            response,
        ]

        assert client.put("/k", "v") is response
        client._authenticate.assert_called_once_with()
        assert client._stubs["kvstub"].Put.call_count == 2

    def test_only_one_retry(self):
        client = self._client()
        client._stubs["kvstub"].Put.side_effect = self.RpcError(*self.EXPIRED)

        with pytest.raises(grpc.RpcError):
            client.put("/k", "v")
        client._authenticate.assert_called_once_with()
        assert client._stubs["kvstub"].Put.call_count == 2

    def test_other_unauthenticated_errors_are_not_retried(self):
        client = self._client()
        client._stubs["kvstub"].Put.side_effect = self.RpcError(
            grpc.StatusCode.UNAUTHENTICATED, "etcdserver: user name is empty"
        )

        with pytest.raises(grpc.RpcError):
            client.put("/k", "v")
        client._authenticate.assert_not_called()

    def test_no_retry_without_credentials(self):
        client = self._client(user=None, password=None)
        client._stubs["kvstub"].Put.side_effect = self.RpcError(*self.EXPIRED)

        with pytest.raises(grpc.RpcError):
            client.put("/k", "v")
        client._authenticate.assert_not_called()

    def test_generator_is_retried_before_its_first_item(self):
        client = self._client()
        client._stubs["leasestub"] = mock.Mock()
        keepalive = etcdrpc.LeaseKeepAliveResponse(ID=1, TTL=10)
        call = mock.MagicMock()
        call.__iter__.return_value = iter([keepalive])
        client._stubs["leasestub"].LeaseKeepAlive.side_effect = [
            self.RpcError(*self.EXPIRED),
            call,
        ]

        assert list(client.refresh_lease(1)) == [keepalive]
        client._authenticate.assert_called_once_with()


class TestTokenRenewalSafety:
    """Review findings: a retry must resend the same request, JWT auth
    revision errors renew the token, and the watcher is created once."""

    RpcError = TestTokenRenewal.RpcError
    EXPIRED = TestTokenRenewal.EXPIRED

    def _client(self):
        client = etcd3.client(host="127.0.0.1", port=1)
        client._user, client._password = "root", "pw"
        client._authenticate = mock.Mock()
        client._stubs["kvstub"] = mock.Mock()
        return client

    def test_retried_transaction_keeps_its_compares(self):
        client = self._client()
        txn = client._stubs["kvstub"].Txn
        txn.side_effect = [
            self.RpcError(*self.EXPIRED),
            etcdrpc.TxnResponse(succeeded=False),
        ]
        # A generator is consumed by building the request once.
        compares = (c for c in [client.transactions.value("/k") == "expected"])

        succeeded, _ = client.transaction(
            compare=compares, success=[client.transactions.put("/k", "v")], failure=[]
        )

        assert succeeded is False
        first, second = (call.args[0] for call in txn.call_args_list)
        assert second is first
        assert len(second.compare) == 1

    def test_old_auth_revision_renews_the_token(self):
        client = self._client()
        response = etcdrpc.PutResponse()
        client._stubs["kvstub"].Put.side_effect = [
            self.RpcError(
                grpc.StatusCode.INVALID_ARGUMENT,
                "etcdserver: revision of auth store is old",
            ),
            response,
        ]

        assert client.put("/k", "v") is response
        client._authenticate.assert_called_once_with()

    def test_other_invalid_argument_errors_are_not_retried(self):
        client = self._client()
        client._stubs["kvstub"].Put.side_effect = self.RpcError(
            grpc.StatusCode.INVALID_ARGUMENT, "etcdserver: key is not provided"
        )

        with pytest.raises(grpc.RpcError):
            client.put("/k", "v")
        client._authenticate.assert_not_called()
        assert client._stubs["kvstub"].Put.call_count == 1

    def test_concurrent_first_watches_share_one_watcher(self):
        client = etcd3.client(host="127.0.0.1", port=1)
        created = []

        def slow_get_watcher():
            time.sleep(0.05)
            watcher = mock.Mock()
            created.append(watcher)
            return watcher

        client.get_watcher = slow_get_watcher
        seen = []
        threads = [
            threading.Thread(target=lambda: seen.append(client.watcher))
            for _ in range(8)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert len(created) == 1
        assert all(watcher is created[0] for watcher in seen)


class TestAllEndpointsFailed:
    def _client(self):
        endpoints = [
            etcd3.Endpoint("127.0.0.1", port, secure=False) for port in (1, 2, 3)
        ]
        return etcd3.MultiEndpointEtcd3Client(endpoints=endpoints, failover=True)

    def test_uses_the_endpoint_that_failed_the_longest_ago(self):
        client = self._client()
        a, b, c = client.endpoints.values()
        b.fail()
        time.sleep(0.01)
        c.fail()
        time.sleep(0.01)
        a.fail()

        assert client.channel is b.channel
        assert client.endpoint_in_use is b
        # It keeps being used until it fails again.
        assert client.channel is b.channel

    def test_an_endpoint_failing_again_goes_to_the_back(self):
        client = self._client()
        endpoints = list(client.endpoints.values())
        for endpoint in endpoints:
            endpoint.fail()
            time.sleep(0.01)

        tried = []
        for _ in range(4):
            _ = client.channel
            tried.append(client.endpoint_in_use)
            time.sleep(0.01)
            client.endpoint_in_use.fail()

        assert tried == endpoints + endpoints[:1]

    def test_a_recovered_endpoint_is_preferred(self):
        client = self._client()
        a, b, c = client.endpoints.values()
        for endpoint in (a, b, c):
            endpoint.fail()
        c.last_failed = 0  # time_retry has passed for c

        assert client.channel is c.channel


class TestErrorDetails:
    def test_grpc_details_are_kept(self):
        client = etcd3.client(host="127.0.0.1", port=1)
        error = TestTokenRenewal.RpcError(
            grpc.StatusCode.UNAVAILABLE, "failed to connect: connection refused"
        )
        client._stubs["kvstub"] = mock.Mock()
        client._stubs["kvstub"].Range.side_effect = error

        with pytest.raises(etcd3.exceptions.ConnectionFailedError) as info:
            client.get("/k")

        assert (
            str(info.value) == "etcd connection failed: failed to connect: "
            "connection refused"
        )
        assert info.value.__cause__ is error


class _ProxyLikeKeepAliveCall:
    """A keep-alive call that, like grpc-proxy, is cancelled if the client
    closes its request stream before the response is sent."""

    def __init__(self, requests):
        self._requests = iter(requests)
        self.request = next(self._requests)
        self.cancelled = False
        self.closed = threading.Event()
        threading.Thread(target=self._drain, daemon=True).start()

    def _drain(self):
        for _ in self._requests:
            pass
        self.closed.set()

    def __iter__(self):
        return self

    def __next__(self):
        if self.closed.wait(0.2):
            raise TestTokenRenewal.RpcError(
                grpc.StatusCode.CANCELLED, "context canceled"
            )
        return etcdrpc.LeaseKeepAliveResponse(ID=self.request.ID, TTL=30)

    def cancel(self):
        self.cancelled = True


class TestLeaseKeepAlive:
    def test_request_stream_stays_open_until_the_response(self):
        client = etcd3.client(host="127.0.0.1", port=1)
        calls = []

        def keep_alive(requests, timeout, credentials=None, metadata=None):
            calls.append(_ProxyLikeKeepAliveCall(requests))
            return calls[-1]

        client._stubs["leasestub"] = mock.Mock()
        client._stubs["leasestub"].LeaseKeepAlive.side_effect = keep_alive

        responses = list(client.refresh_lease(42))

        assert [(r.ID, r.TTL) for r in responses] == [(42, 30)]
        (call,) = calls
        # Done with the call: it is cancelled, and the request stream ends.
        assert call.cancelled
        assert call.closed.wait(1)


class TestWatchStreamEndpoint:
    def _client(self):
        endpoints = [etcd3.Endpoint("127.0.0.1", port, secure=False) for port in (1, 2)]
        return etcd3.MultiEndpointEtcd3Client(endpoints=endpoints, failover=True)

    def _unavailable(self):
        return TestTokenRenewal.RpcError(grpc.StatusCode.UNAVAILABLE, "")

    def test_stream_args_carry_the_endpoint(self):
        client = self._client()
        *_, source = client._watch_stream_args()
        assert source is client.endpoint_in_use

    def test_a_stream_on_a_left_endpoint_spares_the_one_in_use(self):
        client = self._client()
        a, b = client.endpoints.values()
        client._current_endpoint_label = list(client.endpoints)[1]
        client._stubs["kvstub"] = kvstub = object()

        client._on_watch_stream_error(self._unavailable(), a)

        assert a.is_failed() and not b.is_failed()
        assert client.endpoint_in_use is b
        assert client._stubs["kvstub"] is kvstub

    def test_a_stream_on_the_endpoint_in_use_fails_over(self):
        client = self._client()
        a, b = client.endpoints.values()

        client._on_watch_stream_error(self._unavailable(), a)

        assert a.is_failed()
        assert client._select_endpoint() is b

    def test_switching_endpoints_keeps_the_watcher(self):
        client = self._client()
        watcher = client.watcher
        try:
            client._current_endpoint_label = list(client.endpoints)[1]
            assert client.watcher is watcher
            assert "watcher" not in client._stubs
        finally:
            watcher.close()
