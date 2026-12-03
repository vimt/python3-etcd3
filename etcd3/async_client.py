"""The asyncio etcd v3 client, on grpc.aio.

It mirrors the sync client (client.py) method for method: the same names and
arguments, awaited, and ``async for`` where the sync client returns an
iterator. What both share, without IO, is in _common.py.

A client belongs to the event loop it is first used in, as its grpc.aio
channels do: use it from that loop only.
"""

import functools
import random
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Callable,
    Dict,
    Iterable,
    List,
    Literal,
    NoReturn,
    Optional,
    Tuple,
    TypeVar,
    Union,
    cast,
    overload,
)

import grpc
import grpc.aio

from . import _common, etcdrpc, transactions, utils
from ._common import (
    Alarm,
    Endpoint,
    GetAllOptions,
    GrpcOptions,
    KVMetadata,
    PathLike,
    RangeFilterOptions,
    RangeOptions,
    SortOrder,
    SortTarget,
    Status,
    Transactions,
    TxnResponseItem,
)
from .leases import AsyncLease
from .members import AsyncMember
from .utils import BytesOrStr, LeaseLike

if TYPE_CHECKING:
    from typing_extensions import Unpack

_F = TypeVar("_F", bound=Callable[..., Any])
_C = TypeVar("_C", bound="AsyncMultiEndpointEtcd3Client")


def _handle_errors(payload: _F) -> _F:
    """Turn gRPC errors raised by a client method into etcd3 exceptions."""

    @functools.wraps(payload)
    async def handler(
        self: "AsyncMultiEndpointEtcd3Client", *args: Any, **kwargs: Any
    ) -> Any:
        try:
            return await payload(self, *args, **kwargs)
        except grpc.RpcError as exc:
            self._manage_grpc_errors(exc)

    return cast(_F, handler)


def _handle_generator_errors(payload: _F) -> _F:
    """Like _handle_errors, for async generator methods."""

    @functools.wraps(payload)
    async def handler(
        self: "AsyncMultiEndpointEtcd3Client", *args: Any, **kwargs: Any
    ) -> Any:
        try:
            async for item in payload(self, *args, **kwargs):
                yield item
        except grpc.RpcError as exc:
            self._manage_grpc_errors(exc)

    return cast(_F, handler)


class AsyncMultiEndpointEtcd3Client:
    """
    asyncio etcd v3 API client with multiple endpoints: the asyncio
    counterpart of :class:`.MultiEndpointEtcd3Client`.

    With a user and password, the client authenticates on its first call
    (:func:`async_client` does it right away).

    :param endpoints: Endpoints to use in lieu of host and port
    :type endpoints: Iterable(Endpoint), optional
    :param timeout: Timeout for all RPC in seconds
    :type timeout: int or float, optional
    :param user: Username for authentication
    :type user: str, optional
    :param password: Password for authentication
    :type password: str, optional
    :param bool failover: Failover between endpoints, default False
    """

    def __init__(
        self,
        endpoints: Optional[List[Endpoint]] = None,
        timeout: Optional[float] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        failover: bool = False,
    ) -> None:
        self.metadata: Optional[Tuple[Tuple[str, str], ...]] = None
        self.failover = failover

        # Cache GRPC stubs here
        self._stubs: Dict[str, Any] = {}

        if not endpoints:
            raise ValueError("At least one endpoint is required")
        self.endpoints = {ep.netloc: ep for ep in endpoints}
        self._current_endpoint_label = random.choice(list(self.endpoints.keys()))

        self.timeout = timeout
        self.call_credentials: Optional[grpc.CallCredentials] = None
        cred_params = [c is not None for c in (user, password)]
        if any(cred_params) and not all(cred_params):
            raise Exception(
                "if using authentication credentials both user and password "
                "must be specified."
            )
        self._user = user
        self._password = password

        self.transactions = Transactions()

    async def _authenticate(self) -> None:
        """Get a new auth token for the configured user."""
        auth_request = etcdrpc.AuthenticateRequest(
            name=cast(str, self._user), password=cast(str, self._password)
        )
        resp = await self.authstub.Authenticate(auth_request, timeout=self.timeout)
        self.metadata, self.call_credentials = _common.token_auth(
            resp.token, self.endpoints.values()
        )

    async def _ensure_token(self) -> None:
        """Authenticate first, if the client has credentials but no token."""
        if self._user is not None and self.metadata is None:
            await self._authenticate()

    async def _renew_expired_token(self, exc: grpc.RpcError) -> bool:
        """Re-authenticate if `exc` says the auth token is no longer valid.

        Returns whether a new token was obtained, so the failed call can be
        retried.
        """
        if self._user is None or self._password is None:
            return False
        if not _common.is_expired_token_rpc_error(exc):
            return False
        try:
            await self._authenticate()
        except grpc.RpcError as auth_exc:
            self._manage_grpc_errors(auth_exc)
        return True

    async def _call(self, method: Callable[..., Any], request: Any) -> Any:
        """Make a unary RPC, retrying it once with a new token if it expired.

        The request is built once by the caller and sent again as is.
        """
        await self._ensure_token()
        try:
            return await method(
                request,
                timeout=self.timeout,
                credentials=self.call_credentials,
                metadata=self.metadata,
            )
        except grpc.RpcError as exc:
            if not await self._renew_expired_token(exc):
                raise
        return await method(
            request,
            timeout=self.timeout,
            credentials=self.call_credentials,
            metadata=self.metadata,
        )

    # The generated stubs are typed for sync channels: on a grpc.aio channel
    # their calls return awaitables, so they are typed Any here.

    def _get_stub(self, name: str, stub_class: Callable[[Any], Any]) -> Any:
        stub = self._stubs.get(name)
        if stub is None:
            stub = self._stubs[name] = stub_class(self.channel)
        return stub

    @property
    def authstub(self) -> Any:
        return self._get_stub("authstub", etcdrpc.AuthStub)

    @property
    def kvstub(self) -> Any:
        return self._get_stub("kvstub", etcdrpc.KVStub)

    @property
    def clusterstub(self) -> Any:
        return self._get_stub("clusterstub", etcdrpc.ClusterStub)

    @property
    def leasestub(self) -> Any:
        return self._get_stub("leasestub", etcdrpc.LeaseStub)

    @property
    def maintenancestub(self) -> Any:
        return self._get_stub("maintenancestub", etcdrpc.MaintenanceStub)

    def _clear_old_stubs(self) -> None:
        self._stubs.clear()

    @property
    def _current_endpoint_label(self) -> str:
        return self._current_ep_label

    @_current_endpoint_label.setter
    def _current_endpoint_label(self, value: str) -> None:
        if getattr(self, "_current_ep_label", None) is not value:
            self._clear_old_stubs()
        self._current_ep_label = value

    @property
    def endpoint_in_use(self) -> Endpoint:
        """Get the current endpoint in use."""
        return self.endpoints[self._current_endpoint_label]

    @property
    def channel(self) -> grpc.aio.Channel:
        """The grpc.aio channel of the endpoint to use."""
        return self._select_endpoint().aio_channel

    def _select_endpoint(self) -> Endpoint:
        """The endpoint to use (see _common.select_endpoint)."""
        label = _common.select_endpoint(
            self.endpoints, self._current_endpoint_label, self.failover
        )
        self._current_endpoint_label = label
        return self.endpoints[label]

    async def close(self) -> None:
        """Close the client's grpc.aio channels."""
        for endpoint in self.endpoints.values():
            await endpoint.aclose()

    async def __aenter__(self: _C) -> _C:
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()

    @staticmethod
    def get_secure_creds(
        ca_cert: PathLike,
        cert_key: Optional[PathLike] = None,
        cert_cert: Optional[PathLike] = None,
    ) -> grpc.ChannelCredentials:
        return _common.secure_creds(ca_cert, cert_key, cert_cert)

    def _manage_grpc_errors(self, exc: grpc.RpcError) -> NoReturn:
        if exc.code() in _common.FAILED_EP_CODES:
            # Fail over on the next call, if other endpoints are available.
            self.endpoint_in_use.fail()
            self._clear_old_stubs()
        mapped = _common.mapped_error(exc)
        if mapped is None:
            raise
        raise mapped from exc

    @_handle_errors
    async def get_response(
        self, key: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> etcdrpc.RangeResponse:
        """Get the value of a key from etcd."""
        range_request = _common.build_range_request(key, **kwargs)
        return cast(
            etcdrpc.RangeResponse, await self._call(self.kvstub.Range, range_request)
        )

    async def get(
        self, key: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> Tuple[Optional[bytes], Optional[KVMetadata]]:
        """
        Get the value of a key from etcd.

        :param key: key in etcd to get
        :returns: value of key and metadata
        :rtype: bytes, ``KVMetadata``
        """
        range_response = await self.get_response(key, **kwargs)
        if range_response.count < 1:
            return None, None
        kv = range_response.kvs.pop()
        return kv.value, KVMetadata(kv, range_response.header)

    @_handle_errors
    async def get_prefix_response(
        self, key_prefix: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> etcdrpc.RangeResponse:
        """Get a range of keys with a prefix."""
        if any(kwarg in kwargs for kwarg in ("key", "range_end")):
            raise TypeError("Don't use key or range_end with prefix")

        range_request = _common.build_range_request(
            key=key_prefix,
            range_end=utils.prefix_range_end(utils.to_bytes(key_prefix)),
            **kwargs,
        )
        return cast(
            etcdrpc.RangeResponse, await self._call(self.kvstub.Range, range_request)
        )

    async def get_prefix(
        self, key_prefix: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> AsyncIterator[Tuple[bytes, KVMetadata]]:
        """
        Get a range of keys with a prefix: ``async for value, metadata in
        client.get_prefix(prefix)``.

        :param key_prefix: first key in range
        :param keys_only: if True, retrieve only the keys, not the values
        """
        range_response = await self.get_prefix_response(key_prefix, **kwargs)
        for kv in range_response.kvs:
            yield kv.value, KVMetadata(kv, range_response.header)

    @_handle_errors
    async def get_range_response(
        self,
        range_start: BytesOrStr,
        range_end: BytesOrStr,
        sort_order: SortOrder = None,
        sort_target: SortTarget = "key",
        **kwargs: "Unpack[RangeFilterOptions]",
    ) -> etcdrpc.RangeResponse:
        """Get a range of keys."""
        range_request = _common.build_range_request(
            key=range_start,
            range_end=range_end,
            sort_order=sort_order,
            sort_target=sort_target,
            **kwargs,
        )
        return cast(
            etcdrpc.RangeResponse, await self._call(self.kvstub.Range, range_request)
        )

    async def get_range(
        self,
        range_start: BytesOrStr,
        range_end: BytesOrStr,
        **kwargs: "Unpack[RangeOptions]",
    ) -> AsyncIterator[Tuple[bytes, KVMetadata]]:
        """
        Get a range of keys: ``async for value, metadata in ...``.

        :param range_start: first key in range
        :param range_end: last key in range
        """
        range_response = await self.get_range_response(range_start, range_end, **kwargs)
        for kv in range_response.kvs:
            yield kv.value, KVMetadata(kv, range_response.header)

    @_handle_errors
    async def get_all_response(
        self,
        sort_order: SortOrder = None,
        sort_target: SortTarget = "key",
        keys_only: bool = False,
    ) -> etcdrpc.RangeResponse:
        """Get all keys currently stored in etcd."""
        range_request = _common.build_range_request(
            key=b"\0",
            range_end=b"\0",
            sort_order=sort_order,
            sort_target=sort_target,
            keys_only=keys_only,
        )
        return cast(
            etcdrpc.RangeResponse, await self._call(self.kvstub.Range, range_request)
        )

    async def get_all(
        self, **kwargs: "Unpack[GetAllOptions]"
    ) -> AsyncIterator[Tuple[bytes, KVMetadata]]:
        """
        Get all keys currently stored in etcd: ``async for value, metadata
        in ...``.

        :param keys_only: if True, retrieve only the keys, not the values
        """
        range_response = await self.get_all_response(**kwargs)
        for kv in range_response.kvs:
            yield kv.value, KVMetadata(kv, range_response.header)

    @_handle_errors
    async def put(
        self,
        key: BytesOrStr,
        value: BytesOrStr,
        lease: LeaseLike = None,
        prev_kv: bool = False,
    ) -> etcdrpc.PutResponse:
        """
        Save a value to etcd.

        :param key: key in etcd to set
        :param value: value to set key to
        :param lease: Lease to associate with this key.
        :type lease: either :class:`.AsyncLease`, or int (ID of lease)
        :param prev_kv: return the previous key-value pair
        :returns: a response containing a header and the prev_kv
        """
        put_request = _common.build_put_request(
            key, value, lease=lease, prev_kv=prev_kv
        )
        return cast(etcdrpc.PutResponse, await self._call(self.kvstub.Put, put_request))

    @_handle_errors
    async def put_if_not_exists(
        self, key: BytesOrStr, value: BytesOrStr, lease: LeaseLike = None
    ) -> bool:
        """
        Atomically puts a value only if the key previously had no value.

        :returns: ``True`` if the put was successful, ``False`` otherwise
        """
        status, _ = await self.transaction(
            compare=[self.transactions.create(key) == "0"],
            success=[self.transactions.put(key, value, lease=lease)],
            failure=[],
        )
        return status

    @_handle_errors
    async def replace(
        self, key: BytesOrStr, initial_value: BytesOrStr, new_value: BytesOrStr
    ) -> bool:
        """
        Atomically replace the value of a key with a new value, if it still
        has `initial_value`.

        :returns: ``True`` if the replace was successful, ``False`` otherwise
        """
        status, _ = await self.transaction(
            compare=[self.transactions.value(key) == initial_value],
            success=[self.transactions.put(key, new_value)],
            failure=[],
        )
        return status

    @overload
    async def delete(
        self,
        key: BytesOrStr,
        prev_kv: bool = ...,
        return_response: Literal[False] = ...,
    ) -> bool: ...

    @overload
    async def delete(
        self, key: BytesOrStr, prev_kv: bool, return_response: Literal[True]
    ) -> etcdrpc.DeleteRangeResponse: ...

    @overload
    async def delete(
        self, key: BytesOrStr, prev_kv: bool = ..., *, return_response: Literal[True]
    ) -> etcdrpc.DeleteRangeResponse: ...

    @_handle_errors
    async def delete(
        self, key: BytesOrStr, prev_kv: bool = False, return_response: bool = False
    ) -> Union[bool, etcdrpc.DeleteRangeResponse]:
        """
        Delete a single key in etcd.

        :param key: key in etcd to delete
        :param prev_kv: return the deleted key-value pair
        :param return_response: return the full response
        :returns: True if the key has been deleted when ``return_response``
                  is False, else the response
        """
        delete_request = _common.build_delete_request(key, prev_kv=prev_kv)
        delete_response = cast(
            etcdrpc.DeleteRangeResponse,
            await self._call(self.kvstub.DeleteRange, delete_request),
        )
        if return_response:
            return delete_response
        return delete_response.deleted >= 1

    @_handle_errors
    async def delete_prefix(self, prefix: BytesOrStr) -> etcdrpc.DeleteRangeResponse:
        """Delete a range of keys with a prefix in etcd."""
        delete_request = _common.build_delete_request(
            prefix, range_end=utils.prefix_range_end(utils.to_bytes(prefix))
        )
        return cast(
            etcdrpc.DeleteRangeResponse,
            await self._call(self.kvstub.DeleteRange, delete_request),
        )

    @_handle_errors
    async def status(self) -> Status:
        """Get the status of the responding member."""
        status_request = etcdrpc.StatusRequest()
        status_response = await self._call(self.maintenancestub.Status, status_request)

        leader: Optional[AsyncMember] = None
        async for m in self.members:
            if m.id == status_response.leader:
                leader = m
                break

        return Status(
            status_response.version,
            status_response.dbSize,
            leader,
            status_response.raftIndex,
            status_response.raftTerm,
        )

    @_handle_errors
    async def transaction(
        self,
        compare: Iterable[transactions.BaseCompare],
        success: Optional[Iterable[transactions.Op]] = None,
        failure: Optional[Iterable[transactions.Op]] = None,
    ) -> Tuple[bool, List[TxnResponseItem]]:
        """
        Perform a transaction; see :meth:`.MultiEndpointEtcd3Client.transaction`.

        :param compare: A list of comparisons to make
        :param success: A list of operations to perform if all the comparisons
                        are true
        :param failure: A list of operations to perform if any of the
                        comparisons are false
        :return: A tuple of (operation status, responses)
        """
        transaction_request = _common.build_txn_request(compare, success, failure)
        txn_response = await self._call(self.kvstub.Txn, transaction_request)
        return _common.txn_result(txn_response)

    @_handle_errors
    async def lease(self, ttl: int, lease_id: Optional[int] = None) -> AsyncLease:
        """
        Create a new lease.

        :param ttl: Requested time to live
        :param lease_id: Requested ID for the lease
        :returns: new lease
        :rtype: :class:`.AsyncLease`
        """
        lease_grant_request = etcdrpc.LeaseGrantRequest(TTL=ttl, ID=lease_id)
        lease_grant_response = await self._call(
            self.leasestub.LeaseGrant, lease_grant_request
        )
        return AsyncLease(
            lease_id=lease_grant_response.ID,
            ttl=lease_grant_response.TTL,
            etcd_client=self,
        )

    @_handle_errors
    async def revoke_lease(self, lease_id: int) -> None:
        """
        Revoke a lease.

        :param lease_id: ID of the lease to revoke.
        """
        lease_revoke_request = etcdrpc.LeaseRevokeRequest(ID=lease_id)
        await self._call(self.leasestub.LeaseRevoke, lease_revoke_request)

    @_handle_generator_errors
    async def refresh_lease(
        self, lease_id: int
    ) -> AsyncIterator[etcdrpc.LeaseKeepAliveResponse]:
        """Send one keep-alive for a lease: ``async for response in ...``."""
        keep_alive_request = etcdrpc.LeaseKeepAliveRequest(ID=lease_id)
        response = await self._keep_alive_once(keep_alive_request)
        if response is not None:
            yield response

    async def _keep_alive_once(
        self, request: etcdrpc.LeaseKeepAliveRequest
    ) -> Optional[etcdrpc.LeaseKeepAliveResponse]:
        """Send one keep-alive and return its response.

        The request stream stays open until the response arrives (grpc-proxy
        cancels the call if it is closed first); the call is then cancelled,
        since etcd keeps a keep-alive stream open for more requests.
        """
        await self._ensure_token()
        call = self.leasestub.LeaseKeepAlive(
            timeout=self.timeout,
            credentials=self.call_credentials,
            metadata=self.metadata,
        )
        try:
            await call.write(request)
            response = await call.read()
            if response is grpc.aio.EOF:
                return None
            return cast(etcdrpc.LeaseKeepAliveResponse, response)
        finally:
            call.cancel()

    @_handle_errors
    async def get_lease_info(self, lease_id: int) -> etcdrpc.LeaseTimeToLiveResponse:
        ttl_request = etcdrpc.LeaseTimeToLiveRequest(ID=lease_id, keys=True)
        return cast(
            etcdrpc.LeaseTimeToLiveResponse,
            await self._call(self.leasestub.LeaseTimeToLive, ttl_request),
        )

    @_handle_errors
    async def add_member(self, urls: List[str]) -> AsyncMember:
        """
        Add a member into the cluster.

        :returns: new member
        :rtype: :class:`.AsyncMember`
        """
        member_add_request = etcdrpc.MemberAddRequest(peerURLs=urls)
        member_add_response = await self._call(
            self.clusterstub.MemberAdd, member_add_request
        )
        member = member_add_response.member
        return AsyncMember(
            member.ID,
            member.name,
            list(member.peerURLs),
            list(member.clientURLs),
            etcd_client=self,
        )

    @_handle_errors
    async def remove_member(self, member_id: int) -> None:
        """
        Remove an existing member from the cluster.

        :param member_id: ID of the member to remove
        """
        member_rm_request = etcdrpc.MemberRemoveRequest(ID=member_id)
        await self._call(self.clusterstub.MemberRemove, member_rm_request)

    @_handle_errors
    async def update_member(self, member_id: int, peer_urls: List[str]) -> None:
        """
        Update the configuration of an existing member in the cluster.

        :param member_id: ID of the member to update
        :param peer_urls: new list of peer urls the member will use to
                          communicate with the cluster
        """
        member_update_request = etcdrpc.MemberUpdateRequest(
            ID=member_id, peerURLs=peer_urls
        )
        await self._call(self.clusterstub.MemberUpdate, member_update_request)

    @property
    def members(self) -> AsyncIterator[AsyncMember]:
        """
        All members of the cluster: ``async for member in client.members``.
        """
        return self._members()

    @_handle_generator_errors
    async def _members(self) -> AsyncIterator[AsyncMember]:
        member_list_request = etcdrpc.MemberListRequest()
        member_list_response = await self._call(
            self.clusterstub.MemberList, member_list_request
        )
        for member in member_list_response.members:
            yield AsyncMember(
                member.ID,
                member.name,
                list(member.peerURLs),
                list(member.clientURLs),
                etcd_client=self,
            )

    @_handle_errors
    async def compact(self, revision: int, physical: bool = False) -> None:
        """
        Compact the event history in etcd up to a given revision.

        :param revision: revision for the compaction operation
        :param physical: wait until the compaction is physically applied
        """
        compact_request = etcdrpc.CompactionRequest(
            revision=revision, physical=physical
        )
        await self._call(self.kvstub.Compact, compact_request)

    @_handle_errors
    async def defragment(self) -> None:
        """Defragment a member's backend database to recover storage space."""
        defrag_request = etcdrpc.DefragmentRequest()
        await self._call(self.maintenancestub.Defragment, defrag_request)

    @_handle_errors
    async def hash(self) -> int:
        """
        Return the hash of the local KV state.

        :returns: kv state hash
        """
        hash_request = etcdrpc.HashRequest()
        response = await self._call(self.maintenancestub.Hash, hash_request)
        return cast(int, response.hash)

    @_handle_errors
    async def create_alarm(self, member_id: int = 0) -> List[Alarm]:
        """Create an alarm (`no space`); member 0 means every member.

        :returns: list of :class:`.Alarm`
        """
        alarm_request = _common.build_alarm_request("activate", member_id, "no space")
        alarm_response = await self._call(self.maintenancestub.Alarm, alarm_request)
        return [Alarm(alarm.alarm, alarm.memberID) for alarm in alarm_response.alarms]

    @_handle_generator_errors
    async def list_alarms(
        self, member_id: int = 0, alarm_type: Literal["none", "no space"] = "none"
    ) -> AsyncIterator[Alarm]:
        """List the activated alarms: ``async for alarm in ...``.

        :param member_id: The member to list the alarms of; 0 means every
                          member
        :param alarm_type: The alarm type to list
        """
        alarm_request = _common.build_alarm_request("get", member_id, alarm_type)
        alarm_response = await self._call(self.maintenancestub.Alarm, alarm_request)
        for alarm in alarm_response.alarms:
            yield Alarm(alarm.alarm, alarm.memberID)

    @_handle_errors
    async def disarm_alarm(self, member_id: int = 0) -> List[Alarm]:
        """Cancel an alarm; member 0 means every member.

        :returns: List of :class:`.Alarm`
        """
        alarm_request = _common.build_alarm_request("deactivate", member_id, "no space")
        alarm_response = await self._call(self.maintenancestub.Alarm, alarm_request)
        return [Alarm(alarm.alarm, alarm.memberID) for alarm in alarm_response.alarms]

    @_handle_errors
    async def snapshot(self, file_obj: IO[bytes]) -> None:
        """Take a snapshot of the database.

        :param file_obj: A file-like object to write the database contents in.
        """
        await self._ensure_token()
        snapshot_request = etcdrpc.SnapshotRequest()
        call = self.maintenancestub.Snapshot(
            snapshot_request,
            timeout=self.timeout,
            credentials=self.call_credentials,
            metadata=self.metadata,
        )
        async for response in call:
            file_obj.write(response.blob)


class AsyncEtcd3Client(AsyncMultiEndpointEtcd3Client):
    """
    asyncio etcd v3 API client: the asyncio counterpart of
    :class:`.Etcd3Client`, with the same parameters.
    """

    def __init__(
        self,
        host: str = "localhost",
        port: int = 2379,
        ca_cert: Optional[PathLike] = None,
        cert_key: Optional[PathLike] = None,
        cert_cert: Optional[PathLike] = None,
        timeout: Optional[float] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        grpc_options: GrpcOptions = None,
    ) -> None:
        cert_params = [c is not None for c in (cert_cert, cert_key)]
        credentials: Optional[grpc.ChannelCredentials]
        if ca_cert is not None:
            if all(cert_params):
                credentials = self.get_secure_creds(ca_cert, cert_key, cert_cert)
            elif any(cert_params):
                raise ValueError(
                    "to use a secure channel ca_cert is required by itself, "
                    "or cert_cert and cert_key must both be specified."
                )
            else:
                credentials = self.get_secure_creds(ca_cert, None, None)
            self.uses_secure_channel = True
        else:
            self.uses_secure_channel = False
            credentials = None

        ep = Endpoint(
            host,
            port,
            secure=self.uses_secure_channel,
            creds=credentials,
            opts=grpc_options,
        )
        super().__init__(endpoints=[ep], timeout=timeout, user=user, password=password)


async def async_client(
    host: str = "localhost",
    port: int = 2379,
    ca_cert: Optional[PathLike] = None,
    cert_key: Optional[PathLike] = None,
    cert_cert: Optional[PathLike] = None,
    timeout: Optional[float] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    grpc_options: GrpcOptions = None,
) -> AsyncEtcd3Client:
    """Return an AsyncEtcd3Client, authenticated if given a user and password.

    .. code-block:: python

        client = await etcd3.async_client()
        await client.put('/thing/key', 'hello world')
        await client.close()
    """
    client = AsyncEtcd3Client(
        host=host,
        port=port,
        ca_cert=ca_cert,
        cert_key=cert_key,
        cert_cert=cert_cert,
        timeout=timeout,
        user=user,
        password=password,
        grpc_options=grpc_options,
    )
    if user is not None:
        try:
            await client._authenticate()
        except BaseException:
            await client.close()
            raise
    return client
