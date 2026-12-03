"""
Tests for username/password authentication against a real etcd.
"""

import grpc
import pytest

import etcd3
from etcd3 import etcdrpc
from tests.conftest import new_async_client, new_client

pytestmark = pytest.mark.integration

USER = "root"
PASSWORD = "pwd"


@pytest.fixture
def auth_enabled():
    """Enable etcd auth with a root user for the duration of a test."""
    with new_client() as admin:
        auth = etcdrpc.AuthStub(admin.channel)
        auth.RoleAdd(etcdrpc.AuthRoleAddRequest(name="root"))
        auth.UserAdd(etcdrpc.AuthUserAddRequest(name=USER, password=PASSWORD))
        auth.UserGrantRole(etcdrpc.AuthUserGrantRoleRequest(user=USER, role="root"))
        auth.AuthEnable(etcdrpc.AuthEnableRequest())
        try:
            yield
        finally:
            # Always restore an auth-less cluster, or every later test fails.
            token = auth.Authenticate(etcdrpc.AuthenticateRequest(name=USER, password=PASSWORD)).token
            auth.AuthDisable(etcdrpc.AuthDisableRequest(), metadata=(("token", token),))
            auth.UserDelete(etcdrpc.AuthUserDeleteRequest(name=USER))
            auth.RoleDelete(etcdrpc.AuthRoleDeleteRequest(role="root"))


class TestAuth:
    def test_user_pwd_auth(self, auth_enabled):
        with new_client(user=USER, password=PASSWORD) as client:
            assert client.metadata == (("token", client.metadata[0][1]),)
            client.put("/doot/auth", "secret")
            value, _ = client.get("/doot/auth")
            assert value == b"secret"
            assert client.delete("/doot/auth") is True

    def test_auth_watch(self, auth_enabled):
        with new_client(user=USER, password=PASSWORD) as client:
            events, cancel = client.watch("/doot/auth-watch")
            client.put("/doot/auth-watch", "v")
            event = next(events)
            cancel()
            assert event.value == b"v"

    def test_auth_lease_and_lock(self, auth_enabled):
        with new_client(user=USER, password=PASSWORD) as client:
            lease = client.lease(10)
            client.put("/doot/auth-lease", "v", lease=lease)
            assert lease.keys == [b"/doot/auth-lease"]
            lease.revoke()
            with client.lock("auth-lock", ttl=10) as lock:
                assert lock.is_acquired()

    def test_auth_maintenance_calls(self, auth_enabled):
        with new_client(user=USER, password=PASSWORD) as client:
            assert isinstance(client.hash(), int)
            assert client.status().version

    def test_expired_token_is_renewed(self, auth_enabled):
        with new_client(user=USER, password=PASSWORD) as client:
            # A token etcd does not know, as after --auth-token-ttl expires.
            client.metadata = (("token", "expired"),)
            client.put("/doot/auth-renew", "v")
            assert client.metadata[0][1] != "expired"
            assert client.get("/doot/auth-renew")[0] == b"v"

    def test_expired_token_is_renewed_for_a_new_watch_stream(self, auth_enabled):
        with new_client(user=USER, password=PASSWORD) as client:
            client.metadata = (("token", "expired"),)
            events, cancel = client.watch("/doot/auth-renew-watch")
            client.put("/doot/auth-renew-watch", "v")
            assert next(events).value == b"v"
            cancel()

    def test_retried_transaction_keeps_its_compares(self, auth_enabled):
        with new_client(user=USER, password=PASSWORD) as client:
            client.put("/doot/auth-txn", "original")
            client.metadata = (("token", "expired"),)
            compares = (c for c in [client.transactions.value("/doot/auth-txn") == "other"])
            succeeded, _ = client.transaction(
                compare=compares, success=[client.transactions.put("/doot/auth-txn", "overwritten")], failure=[]
            )
            assert succeeded is False
            assert client.get("/doot/auth-txn")[0] == b"original"

    def test_wrong_password(self, auth_enabled):
        with pytest.raises(grpc.RpcError) as excinfo:
            new_client(user=USER, password="wrong")
        assert excinfo.value.code() == grpc.StatusCode.INVALID_ARGUMENT

    def test_unauthenticated_request_rejected(self, auth_enabled):
        with new_client() as client, pytest.raises(grpc.RpcError):
            client.get("/doot/auth")

    async def test_async_client_with_auth(self, auth_enabled):
        client = await new_async_client(user=USER, password=PASSWORD)
        try:
            await client.put("/doot/auth-async", "v")
            assert (await client.get("/doot/auth-async"))[0] == b"v"
            # A token etcd does not know, as after --auth-token-ttl expires.
            client.metadata = (("token", "expired"),)
            assert await client.delete("/doot/auth-async") is True
            assert client.metadata[0][1] != "expired"
        finally:
            await client.close()

    async def test_async_expired_token_is_renewed_for_a_new_watch_stream(self, auth_enabled):
        client = await new_async_client(user=USER, password=PASSWORD)
        try:
            client.metadata = (("token", "expired"),)
            events, cancel = await client.watch("/doot/auth-renew-watch")
            await client.put("/doot/auth-renew-watch", "v")
            assert (await events.__anext__()).value == b"v"
            cancel()
        finally:
            await client.close()

    async def test_async_client_wrong_password(self, auth_enabled):
        with pytest.raises(grpc.RpcError) as excinfo:
            await new_async_client(user=USER, password="wrong")
        assert excinfo.value.code() == grpc.StatusCode.INVALID_ARGUMENT

    def test_user_or_pwd_alone_raises(self):
        with pytest.raises(Exception, match="both user and password"):
            etcd3.client(user="usr")
        with pytest.raises(Exception, match="both user and password"):
            etcd3.client(password="pwd")
