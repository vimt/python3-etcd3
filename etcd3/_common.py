"""What the sync and the asyncio clients share, without IO: request
building, response handling, error mapping and endpoint selection."""

import os
import threading
import time
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Literal, Optional, Sequence, Tuple, Type, TypedDict, Union

import grpc
import grpc.aio

from . import etcdrpc, exceptions, transactions, utils
from .etcdrpc import kv_pb2
from .members import Member

if TYPE_CHECKING:
    from .members import AsyncMember
from .utils import BytesOrStr, LeaseLike

#: Sort order of range requests.
SortOrder = Optional[Literal["ascend", "descend"]]
#: Field range requests are sorted by.
SortTarget = Optional[Literal["key", "version", "create", "mod", "value"]]
#: gRPC channel options, as (key, value) pairs.
GrpcOptions = Optional[Sequence[Tuple[str, Any]]]
#: A filesystem path.
PathLike = Union[str, "os.PathLike[str]"]
#: Items of a transaction's responses: a range response is turned into a list
#: of (value, metadata) pairs; put, delete and nested txn responses are
#: returned as is.
TxnResponseItem = Union[etcdrpc.ResponseOp, List[Tuple[bytes, "KVMetadata"]]]


class RangeFilterOptions(TypedDict, total=False):
    """Keyword arguments of range requests, apart from sorting."""

    limit: Optional[int]
    revision: Optional[int]
    serializable: bool
    keys_only: bool
    count_only: bool
    min_mod_revision: Optional[int]
    max_mod_revision: Optional[int]
    min_create_revision: Optional[int]
    max_create_revision: Optional[int]


class RangeOptions(RangeFilterOptions, total=False):
    """Keyword arguments accepted by get / get_prefix."""

    sort_order: SortOrder
    sort_target: SortTarget


class GetAllOptions(TypedDict, total=False):
    """Keyword arguments accepted by get_all."""

    sort_order: SortOrder
    sort_target: SortTarget
    keys_only: bool


EXCEPTIONS_BY_CODE: Dict[grpc.StatusCode, Type[exceptions.Etcd3Exception]] = {
    grpc.StatusCode.INTERNAL: exceptions.InternalServerError,
    grpc.StatusCode.UNAVAILABLE: exceptions.ConnectionFailedError,
    grpc.StatusCode.DEADLINE_EXCEEDED: exceptions.ConnectionTimeoutError,
    grpc.StatusCode.FAILED_PRECONDITION: exceptions.PreconditionFailedError,
}

#: gRPC codes after which the endpoint is marked failed.
FAILED_EP_CODES = frozenset({grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.INTERNAL})

#: Errors etcd returns for an auth token it no longer accepts, with their gRPC
#: codes: a simple token unused for --auth-token-ttl, or a JWT past its expiry,
#: is invalid; a JWT issued before an auth change (a role edit, say) carries an
#: old auth revision.
EXPIRED_TOKEN_ERRORS = (
    (grpc.StatusCode.UNAUTHENTICATED, "etcdserver: invalid auth token"),
    (grpc.StatusCode.INVALID_ARGUMENT, "etcdserver: revision of auth store is old"),
)


def is_expired_token_error(message: str) -> bool:
    """Whether a watch cancel reason says the auth token is no longer valid."""
    # A cancel reason wraps the error ("rpc error: code = Unauthenticated
    # desc = etcdserver: invalid auth token"), so match on the etcd error text.
    return any(text in message for _, text in EXPIRED_TOKEN_ERRORS)


def is_expired_token_rpc_error(err: BaseException) -> bool:
    """Whether a gRPC error says the auth token is no longer valid.

    Matched on the code and message together: other INVALID_ARGUMENT errors
    must not trigger re-authentication.
    """
    if not isinstance(err, grpc.RpcError):
        return False
    code = err.code() if callable(getattr(err, "code", None)) else None
    details = err.details() if callable(getattr(err, "details", None)) else None
    return any(code == expected_code and details == text for expected_code, text in EXPIRED_TOKEN_ERRORS)


def mapped_error(exc: grpc.RpcError) -> Optional[exceptions.Etcd3Exception]:
    """The etcd3 exception for a gRPC error, None if its code has none."""
    exception = EXCEPTIONS_BY_CODE.get(exc.code())
    if exception is None:
        return None
    # Keep what etcd or gRPC said ("connection refused", "etcdserver:
    # request timed out", ...): the code alone rarely tells why.
    details = exc.details() if callable(getattr(exc, "details", None)) else None
    return exception(details) if details else exception()


class Transactions:
    def __init__(self) -> None:
        self.value = transactions.Value
        self.version = transactions.Version
        self.create = transactions.Create
        self.mod = transactions.Mod

        self.put = transactions.Put
        self.get = transactions.Get
        self.delete = transactions.Delete
        self.txn = transactions.Txn


class KVMetadata:
    def __init__(self, keyvalue: kv_pb2.KeyValue, header: etcdrpc.ResponseHeader) -> None:
        self.key = keyvalue.key
        self.create_revision = keyvalue.create_revision
        self.mod_revision = keyvalue.mod_revision
        self.version = keyvalue.version
        self.lease_id = keyvalue.lease
        self.response_header = header


class Status:
    def __init__(
        self,
        version: str,
        db_size: int,
        leader: Optional[Union[Member, "AsyncMember"]],
        raft_index: int,
        raft_term: int,
    ) -> None:
        self.version = version
        self.db_size = db_size
        self.leader = leader
        self.raft_index = raft_index
        self.raft_term = raft_term


class Alarm:
    def __init__(self, alarm_type: etcdrpc.AlarmType, member_id: int) -> None:
        self.alarm_type = alarm_type
        self.member_id = member_id


class Endpoint:
    """Represents an etcd cluster endpoint.

    :param str host: Endpoint host
    :param int port: Endpoint port
    :param bool secure: Use secure channel, default True
    :param creds: Credentials to use for secure channel, required if
                  secure=True
    :type creds: grpc.ChannelCredentials, optional
    :param time_retry: Seconds to wait before retrying this endpoint after
                       failure, default 300.0
    :type time_retry: int or float
    :param opts: Additional gRPC channel options, as (key, value) pairs
    :type opts: sequence of tuples, optional
    """

    def __init__(
        self,
        host: str,
        port: int,
        secure: bool = True,
        creds: Optional[grpc.ChannelCredentials] = None,
        time_retry: float = 300.0,
        opts: GrpcOptions = None,
    ) -> None:
        self.host = host
        self.netloc = f"{host}:{port}"
        self.secure = secure
        self.protocol = "https" if secure else "http"
        if self.secure and creds is None:
            raise ValueError("Please set TLS credentials for secure connections")
        self.credentials = creds
        self.time_retry = time_retry
        self.in_use = False
        self.last_failed: float = 0
        self._opts = opts
        # Created on first use, so a client only creates the channels it uses.
        self._channel: Optional[grpc.Channel] = None
        self._channel_lock = threading.Lock()
        self._aio_channel: Optional[grpc.aio.Channel] = None

    @property
    def channel(self) -> grpc.Channel:
        """The endpoint's gRPC channel, created on first use."""
        channel = self._channel
        if channel is None:
            with self._channel_lock:
                if self._channel is None:
                    self._channel = self._mkchannel(self._opts)
                channel = self._channel
        return channel

    @channel.setter
    def channel(self, channel: grpc.Channel) -> None:
        # Kept settable, as it was an attribute (e.g. to install an
        # intercepted channel).
        self._channel = channel

    def close(self) -> None:
        with self._channel_lock:
            channel = self._channel
        if channel is not None:
            channel.close()

    @property
    def aio_channel(self) -> grpc.aio.Channel:
        """The endpoint's grpc.aio channel, for the asyncio client.

        Created on first use, in the running event loop: it belongs to that
        loop, so it can only be used there.
        """
        if self._aio_channel is None:
            if self.secure:
                assert self.credentials is not None
                self._aio_channel = grpc.aio.secure_channel(self.netloc, self.credentials, options=self._opts)
            else:
                self._aio_channel = grpc.aio.insecure_channel(self.netloc, options=self._opts)
        return self._aio_channel

    async def aclose(self) -> None:
        """Close the endpoint's grpc.aio channel, if it was created."""
        channel, self._aio_channel = self._aio_channel, None
        if channel is not None:
            await channel.close()

    def fail(self) -> None:
        """Transition the endpoint to a failed state."""
        self.in_use = False
        self.last_failed = time.time()

    def use(self) -> grpc.Channel:
        """Transition the endpoint to an active state."""
        self.mark_used()
        return self.channel

    def mark_used(self) -> None:
        """Transition the endpoint to an active state, without creating its
        sync channel (the asyncio client uses aio_channel)."""
        if self.is_failed():
            raise ValueError("Trying to use a failed node")
        self.in_use = True
        self.last_failed = 0

    def __str__(self) -> str:
        return f"Endpoint({self.protocol}://{self.netloc})"

    def is_failed(self) -> bool:
        """Check if the current endpoint is failed."""
        return (time.time() - self.last_failed) < self.time_retry

    def _mkchannel(self, opts: GrpcOptions) -> grpc.Channel:
        if self.secure:
            assert self.credentials is not None
            return grpc.secure_channel(self.netloc, self.credentials, options=opts)
        else:
            return grpc.insecure_channel(self.netloc, options=opts)


class EtcdTokenCallCredentials(grpc.AuthMetadataPlugin):
    """Metadata wrapper for raw access token credentials."""

    def __init__(self, access_token: str) -> None:
        self._access_token = access_token

    def __call__(self, context: grpc.AuthMetadataContext, callback: grpc.AuthMetadataPluginCallback) -> None:
        metadata = (("token", self._access_token),)
        callback(metadata, None)


def select_endpoint(endpoints: Dict[str, Endpoint], current: str, failover: bool) -> str:
    """The label of the endpoint to use: the current one, unless it has failed
    and failover is on, then the first one that has not failed."""
    endpoint = endpoints[current]
    if not endpoint.is_failed():
        endpoint.mark_used()
        return current
    if not failover:
        # Without failover a failed endpoint is still the one to use: its
        # gRPC channel reconnects by itself, so refusing it until
        # time_retry passes would only keep the client down for that long
        # after etcd is back.
        return current
    for label, endpoint in endpoints.items():
        if not endpoint.is_failed():
            endpoint.mark_used()
            return label
    # Every endpoint has failed recently. Refusing them all until
    # time_retry passes would keep the client down for that long after
    # the cluster is back, so try the one that failed the longest ago:
    # failing again moves it to the back, and the next call tries the
    # next one. Its gRPC channel reconnects by itself.
    return min(endpoints, key=lambda label: endpoints[label].last_failed)


def token_auth(
    token: str, endpoints: Iterable[Endpoint]
) -> Tuple[Tuple[Tuple[str, str], ...], Optional[grpc.CallCredentials]]:
    """The metadata and call credentials sending an auth token.

    Every request sends the token as plain metadata. gRPC refuses to attach
    call credentials to insecure channels (UNAUTHENTICATED: "Established
    channel does not have a sufficient security level"), so they are only
    used when every endpoint is secure.
    """
    credentials = None
    if all(ep.secure for ep in endpoints):
        credentials = grpc.metadata_call_credentials(EtcdTokenCallCredentials(token))
    return (("token", token),), credentials


def secure_creds(
    ca_cert: PathLike, cert_key: Optional[PathLike] = None, cert_cert: Optional[PathLike] = None
) -> grpc.ChannelCredentials:
    cert_key_file = None
    cert_cert_file = None

    with open(ca_cert, "rb") as f:
        ca_cert_file = f.read()

    if cert_key is not None:
        with open(cert_key, "rb") as f:
            cert_key_file = f.read()

    if cert_cert is not None:
        with open(cert_cert, "rb") as f:
            cert_cert_file = f.read()

    return grpc.ssl_channel_credentials(ca_cert_file, cert_key_file, cert_cert_file)


def build_range_request(
    key: BytesOrStr,
    range_end: Optional[BytesOrStr] = None,
    limit: Optional[int] = None,
    revision: Optional[int] = None,
    sort_order: SortOrder = None,
    sort_target: SortTarget = "key",
    serializable: bool = False,
    keys_only: bool = False,
    count_only: bool = False,
    min_mod_revision: Optional[int] = None,
    max_mod_revision: Optional[int] = None,
    min_create_revision: Optional[int] = None,
    max_create_revision: Optional[int] = None,
) -> etcdrpc.RangeRequest:
    range_request = etcdrpc.RangeRequest()
    range_request.key = utils.to_bytes(key)
    range_request.keys_only = keys_only
    range_request.count_only = count_only
    range_request.serializable = serializable

    if range_end is not None:
        range_request.range_end = utils.to_bytes(range_end)
    if limit is not None:
        range_request.limit = limit
    if revision is not None:
        range_request.revision = revision
    if min_mod_revision is not None:
        range_request.min_mod_revision = min_mod_revision
    if max_mod_revision is not None:
        range_request.max_mod_revision = max_mod_revision
    if min_create_revision is not None:
        range_request.min_create_revision = min_create_revision
    if max_create_revision is not None:
        range_request.max_create_revision = max_create_revision

    sort_orders = {
        None: etcdrpc.RangeRequest.NONE,
        "ascend": etcdrpc.RangeRequest.ASCEND,
        "descend": etcdrpc.RangeRequest.DESCEND,
    }
    request_sort_order = sort_orders.get(sort_order)
    if request_sort_order is None:
        raise ValueError(f'unknown sort order: "{sort_order}"')
    range_request.sort_order = request_sort_order

    sort_targets = {
        None: etcdrpc.RangeRequest.KEY,
        "key": etcdrpc.RangeRequest.KEY,
        "version": etcdrpc.RangeRequest.VERSION,
        "create": etcdrpc.RangeRequest.CREATE,
        "mod": etcdrpc.RangeRequest.MOD,
        "value": etcdrpc.RangeRequest.VALUE,
    }
    request_sort_target = sort_targets.get(sort_target)
    if request_sort_target is None:
        raise ValueError('sort_target must be one of "key", "version", "create", "mod" or "value"')
    range_request.sort_target = request_sort_target

    return range_request


def build_put_request(
    key: BytesOrStr, value: BytesOrStr, lease: LeaseLike = None, prev_kv: bool = False
) -> etcdrpc.PutRequest:
    put_request = etcdrpc.PutRequest()
    put_request.key = utils.to_bytes(key)
    put_request.value = utils.to_bytes(value)
    put_request.lease = utils.lease_to_id(lease)
    put_request.prev_kv = prev_kv

    return put_request


def build_delete_request(
    key: BytesOrStr, range_end: Optional[BytesOrStr] = None, prev_kv: bool = False
) -> etcdrpc.DeleteRangeRequest:
    delete_request = etcdrpc.DeleteRangeRequest()
    delete_request.key = utils.to_bytes(key)
    delete_request.prev_kv = prev_kv

    if range_end is not None:
        delete_request.range_end = utils.to_bytes(range_end)

    return delete_request


def ops_to_requests(ops: Optional[Iterable[transactions.Op]]) -> List[etcdrpc.RequestOp]:
    """
    Return a list of grpc requests.

    Returns list from an input list of etcd3.transactions.{Put, Get,
    Delete, Txn} objects.
    """
    request_ops: List[etcdrpc.RequestOp] = []
    for op in ops if ops is not None else ():
        if isinstance(op, transactions.Put):
            put = build_put_request(op.key, op.value, op.lease, op.prev_kv)
            request_ops.append(etcdrpc.RequestOp(request_put=put))

        elif isinstance(op, transactions.Get):
            get = build_range_request(op.key, op.range_end)
            request_ops.append(etcdrpc.RequestOp(request_range=get))

        elif isinstance(op, transactions.Delete):
            delete = build_delete_request(op.key, op.range_end, op.prev_kv)
            request_ops.append(etcdrpc.RequestOp(request_delete_range=delete))

        elif isinstance(op, transactions.Txn):
            txn = etcdrpc.TxnRequest(
                compare=[c.build_message() for c in op.compare],
                success=ops_to_requests(op.success),
                failure=ops_to_requests(op.failure),
            )
            request_ops.append(etcdrpc.RequestOp(request_txn=txn))

        else:
            raise Exception(f"Unknown request class {op.__class__}")
    return request_ops


def build_txn_request(
    compare: Iterable[transactions.BaseCompare],
    success: Optional[Iterable[transactions.Op]] = None,
    failure: Optional[Iterable[transactions.Op]] = None,
) -> etcdrpc.TxnRequest:
    return etcdrpc.TxnRequest(
        compare=[c.build_message() for c in compare], success=ops_to_requests(success), failure=ops_to_requests(failure)
    )


def txn_result(txn_response: etcdrpc.TxnResponse) -> Tuple[bool, List[TxnResponseItem]]:
    """A transaction's status and responses, as the clients return them."""
    responses: List[TxnResponseItem] = []
    for response in txn_response.responses:
        response_type = response.WhichOneof("response")
        if response_type in ["response_put", "response_delete_range", "response_txn"]:
            responses.append(response)

        elif response_type == "response_range":
            range_kvs: List[Tuple[bytes, KVMetadata]] = []
            for kv in response.response_range.kvs:
                range_kvs.append((kv.value, KVMetadata(kv, txn_response.header)))

            responses.append(range_kvs)

    return txn_response.succeeded, responses


def build_alarm_request(
    alarm_action: Literal["get", "activate", "deactivate"], member_id: int, alarm_type: Literal["none", "no space"]
) -> etcdrpc.AlarmRequest:
    alarm_request = etcdrpc.AlarmRequest()

    if alarm_action == "get":
        alarm_request.action = etcdrpc.AlarmRequest.GET
    elif alarm_action == "activate":
        alarm_request.action = etcdrpc.AlarmRequest.ACTIVATE
    elif alarm_action == "deactivate":
        alarm_request.action = etcdrpc.AlarmRequest.DEACTIVATE
    else:
        raise ValueError(f"Unknown alarm action: {alarm_action}")

    alarm_request.memberID = member_id

    if alarm_type == "none":
        alarm_request.alarm = etcdrpc.NONE
    elif alarm_type == "no space":
        alarm_request.alarm = etcdrpc.NOSPACE
    else:
        raise ValueError(f"Unknown alarm type: {alarm_type}")

    return alarm_request
