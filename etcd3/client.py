import functools
import os
import queue
import random
import threading
import time
import weakref
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    NoReturn,
    Optional,
    Sequence,
    Tuple,
    TypedDict,
    TypeVar,
    Union,
    cast,
    overload,
)

import grpc
import grpc._channel

from . import etcdrpc, exceptions, leases, locks, transactions, utils, watch
from .etcdrpc import kv_pb2
from .events import Event
from .members import Member
from .utils import BytesOrStr, LeaseLike
from .watch import WatchCallback, WatchOptions, WatchResponse

if TYPE_CHECKING:
    from typing_extensions import Unpack

#: Sort order of range requests.
SortOrder = Optional[Literal["ascend", "descend"]]
#: Field range requests are sorted by.
SortTarget = Optional[Literal["key", "version", "create", "mod", "value"]]
#: gRPC channel options, as (key, value) pairs.
GrpcOptions = Optional[Sequence[Tuple[str, Any]]]
#: A filesystem path.
PathLike = Union[str, "os.PathLike[str]"]
#: Iterator of watch events and a function cancelling the watch.
EventsAndCancel = Tuple[Iterator[Event], Callable[[], None]]
#: Iterator of watch responses and a function cancelling the watch.
ResponsesAndCancel = Tuple[Iterator[WatchResponse], Callable[[], None]]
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


_F = TypeVar("_F", bound=Callable[..., Any])
_S = TypeVar("_S")
_R = TypeVar("_R")
_C = TypeVar("_C", bound="MultiEndpointEtcd3Client")

_EXCEPTIONS_BY_CODE = {
    grpc.StatusCode.INTERNAL: exceptions.InternalServerError,
    grpc.StatusCode.UNAVAILABLE: exceptions.ConnectionFailedError,
    grpc.StatusCode.DEADLINE_EXCEEDED: exceptions.ConnectionTimeoutError,
    grpc.StatusCode.FAILED_PRECONDITION: exceptions.PreconditionFailedError,
}

_FAILED_EP_CODES = [
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.INTERNAL,
]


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
    def __init__(
        self, keyvalue: kv_pb2.KeyValue, header: etcdrpc.ResponseHeader
    ) -> None:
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
        leader: Optional[Member],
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
        self.channel = self._mkchannel(opts)

    def close(self) -> None:
        self.channel.close()

    def fail(self) -> None:
        """Transition the endpoint to a failed state."""
        self.in_use = False
        self.last_failed = time.time()

    def use(self) -> grpc.Channel:
        """Transition the endpoint to an active state."""
        if self.is_failed():
            raise ValueError("Trying to use a failed node")
        self.in_use = True
        self.last_failed = 0
        return self.channel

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

    def __call__(
        self,
        context: grpc.AuthMetadataContext,
        callback: grpc.AuthMetadataPluginCallback,
    ) -> None:
        metadata = (("token", self._access_token),)
        callback(metadata, None)


def _handle_errors(payload: _F) -> _F:
    """Turn gRPC errors raised by a client method into etcd3 exceptions."""

    @functools.wraps(payload)
    def handler(self: "MultiEndpointEtcd3Client", *args: Any, **kwargs: Any) -> Any:
        try:
            return payload(self, *args, **kwargs)
        except grpc.RpcError as exc:
            self._manage_grpc_errors(exc)

    return cast(_F, handler)


def _handle_generator_errors(payload: _F) -> _F:
    """Like _handle_errors, for generator methods."""

    @functools.wraps(payload)
    def handler(self: "MultiEndpointEtcd3Client", *args: Any, **kwargs: Any) -> Any:
        try:
            yield from payload(self, *args, **kwargs)
        except grpc.RpcError as exc:
            self._manage_grpc_errors(exc)

    return cast(_F, handler)


class MultiEndpointEtcd3Client:
    """
    etcd v3 API client with multiple endpoints.

    When failover is enabled, requests still will not be auto-retried.
    Instead, the application may retry the request, and the ``Etcd3Client``
    will then attempt to send it to a different endpoint that has not recently
    failed. If all configured endpoints have failed, it uses the one that
    failed the longest ago, so the client works again as soon as the cluster
    is back; an endpoint that fails again goes to the back of that order.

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
        # The watcher outlives endpoint changes, so it is not a stub.
        self._watcher: Optional[watch.Watcher] = None
        self._watcher_lock = threading.Lock()

        # Step 1: setup endpoints
        if not endpoints:
            raise ValueError("At least one endpoint is required")
        self.endpoints = {ep.netloc: ep for ep in endpoints}
        self._current_endpoint_label = random.choice(list(self.endpoints.keys()))

        # Step 2: if auth is enabled, call the auth endpoint
        self.timeout = timeout
        self.call_credentials: Optional[grpc.CallCredentials] = None
        cred_params = [c is not None for c in (user, password)]

        self._user = user
        self._password = password
        if all(cred_params):
            self._authenticate()

        elif any(cred_params):
            raise Exception(
                "if using authentication credentials both user and password "
                "must be specified."
            )

        self.transactions = Transactions()

    def _authenticate(self) -> None:
        """Get a new auth token for the configured user."""
        auth_request = etcdrpc.AuthenticateRequest(
            name=cast(str, self._user), password=cast(str, self._password)
        )
        resp = self.authstub.Authenticate(auth_request, self.timeout)
        # Every request sends the token as plain metadata. gRPC refuses to
        # attach call credentials to insecure channels (UNAUTHENTICATED:
        # "Established channel does not have a sufficient security level"),
        # so they are only used when every endpoint is secure.
        self.metadata = (("token", resp.token),)
        if all(ep.secure for ep in self.endpoints.values()):
            self.call_credentials = grpc.metadata_call_credentials(
                EtcdTokenCallCredentials(resp.token)
            )

    def _renew_expired_token(self, exc: grpc.RpcError) -> bool:
        """Re-authenticate if `exc` says the auth token is no longer valid.

        etcd drops a simple token after --auth-token-ttl without use, and a
        JWT token at its expiry. Returns whether a new token was obtained, so
        the failed call can be retried.
        """
        if self._user is None or self._password is None:
            return False
        if not watch.is_expired_token_rpc_error(exc):
            return False
        try:
            self._authenticate()
        except grpc.RpcError as auth_exc:
            self._manage_grpc_errors(auth_exc)
        return True

    def _call(self, method: Callable[..., _R], request: Any) -> _R:
        """Make a unary RPC, retrying it once with a new token if it expired.

        The request is built once by the caller and sent again as is, so a
        retry cannot differ from the first attempt (say, after the caller's
        compare iterable was consumed building it).
        """
        try:
            return method(
                request,
                self.timeout,
                credentials=self.call_credentials,
                metadata=self.metadata,
            )
        except grpc.RpcError as exc:
            if not self._renew_expired_token(exc):
                raise
        return method(
            request,
            self.timeout,
            credentials=self.call_credentials,
            metadata=self.metadata,
        )

    def _call_stream(self, start: Callable[[], Iterable[_R]]) -> Iterator[_R]:
        """Iterate a streaming RPC, restarting it once with a new token if the
        token expired before the first response."""
        yielded = False
        try:
            for response in start():
                yielded = True
                yield response
            return
        except grpc.RpcError as exc:
            if yielded or not self._renew_expired_token(exc):
                raise
        yield from start()

    def _get_stub(self, name: str, stub_class: Callable[[grpc.Channel], _S]) -> _S:
        stub = self._stubs.get(name)
        if stub is None:
            stub = self._stubs[name] = stub_class(self.channel)
        return cast(_S, stub)

    @property
    def authstub(self) -> etcdrpc.AuthStub:
        return self._get_stub("authstub", etcdrpc.AuthStub)

    @property
    def kvstub(self) -> etcdrpc.KVStub:
        return self._get_stub("kvstub", etcdrpc.KVStub)

    @property
    def clusterstub(self) -> etcdrpc.ClusterStub:
        return self._get_stub("clusterstub", etcdrpc.ClusterStub)

    @property
    def leasestub(self) -> etcdrpc.LeaseStub:
        return self._get_stub("leasestub", etcdrpc.LeaseStub)

    @property
    def maintenancestub(self) -> etcdrpc.MaintenanceStub:
        return self._get_stub("maintenancestub", etcdrpc.MaintenanceStub)

    def get_watcher(self) -> watch.Watcher:
        watchstub = etcdrpc.WatchStub(self.channel)
        return watch.Watcher(
            watchstub,
            timeout=self.timeout,
            call_credentials=self.call_credentials,
            metadata=self.metadata,
            stream_factory=self._watch_stream_args,
            renew_token=self._renew_token_for_watcher,
            on_stream_error=self._on_watch_stream_error,
        )

    def _watch_stream_args(self) -> watch.StreamArgs:
        """What each watch stream, including a reconnect, is opened with; the
        endpoint comes back to _on_watch_stream_error if the stream fails."""
        endpoint = self._select_endpoint()
        stub = etcdrpc.WatchStub(endpoint.channel)
        return stub, self.call_credentials, self.metadata, endpoint

    def _on_watch_stream_error(self, err: Exception, source: Any) -> None:
        """Fail over to another endpoint when a watch stream broke on one."""
        if not self.failover or not isinstance(err, grpc.RpcError):
            return
        if err.code() not in _FAILED_EP_CODES or not isinstance(source, Endpoint):
            return
        # The endpoint the stream was opened on, which other calls may have
        # left for a healthy one since: only a failure of the endpoint in
        # use moves the client to another.
        source.fail()
        if source is self.endpoint_in_use:
            self._clear_old_stubs()

    def _renew_token_for_watcher(self) -> bool:
        if self._user is None or self._password is None:
            return False
        self._authenticate()
        return True

    @property
    def watcher(self) -> watch.Watcher:
        # Two threads making their first watch must share one watcher: a
        # second one would replace the first, and cancel_watch() would then
        # look for the first one's watches on the wrong watcher.
        with self._watcher_lock:
            if self._watcher is None:
                self._watcher = self.get_watcher()
            return self._watcher

    @watcher.setter
    def watcher(self, value: watch.Watcher) -> None:
        with self._watcher_lock:
            self._watcher = value

    def _clear_old_stubs(self) -> None:
        # The watcher is kept apart from the stubs and survives: it reopens
        # its stream on the endpoint now in use and resumes its watches.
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
    def channel(self) -> grpc.Channel:
        """The gRPC channel of the endpoint to use (see _select_endpoint)."""
        return self._select_endpoint().channel

    def _select_endpoint(self) -> Endpoint:
        """The endpoint to use: the current one, unless it has failed and
        failover is on, then the first one that has not failed."""
        current = self.endpoint_in_use
        if not self.failover or not current.is_failed():
            # Without failover a failed endpoint is still the one to use: its
            # gRPC channel reconnects by itself, so refusing it until
            # time_retry passes would only keep the client down for that long
            # after etcd is back.
            return current
        for label, endpoint in self.endpoints.items():
            if not endpoint.is_failed():
                self._current_endpoint_label = label
                return endpoint
        # Every endpoint has failed recently. Refusing them all until
        # time_retry passes would keep the client down for that long after
        # the cluster is back, so try the one that failed the longest ago:
        # failing again moves it to the back, and the next call tries the
        # next one. Its gRPC channel reconnects by itself.
        label = min(self.endpoints, key=lambda lb: self.endpoints[lb].last_failed)
        self._current_endpoint_label = label
        return self.endpoints[label]

    def close(self) -> None:
        """Call the GRPC channel close semantics."""
        with self._watcher_lock:
            watcher = self._watcher
        if watcher is not None:
            watcher.close()
        for endpoint in self.endpoints.values():
            endpoint.close()

    def __enter__(self: "_C") -> "_C":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    @staticmethod
    def get_secure_creds(
        ca_cert: PathLike,
        cert_key: Optional[PathLike] = None,
        cert_cert: Optional[PathLike] = None,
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

    def _manage_grpc_errors(self, exc: grpc.RpcError) -> NoReturn:
        code = exc.code()
        if code in _FAILED_EP_CODES:
            # This sets the current node to failed.
            # If others are available, they will be used on
            # subsequent requests.
            self.endpoint_in_use.fail()
            self._clear_old_stubs()
        exception = _EXCEPTIONS_BY_CODE.get(code)
        if exception is None:
            raise
        # Keep what etcd or gRPC said ("connection refused", "etcdserver:
        # request timed out", ...): the code alone rarely tells why.
        details = exc.details() if callable(getattr(exc, "details", None)) else None
        if details:
            raise exception(details) from exc
        raise exception() from exc

    def _build_get_range_request(
        self,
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
            raise ValueError(
                'sort_target must be one of "key", '
                '"version", "create", "mod" or "value"'
            )
        range_request.sort_target = request_sort_target

        return range_request

    @_handle_errors
    def get_response(
        self, key: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> etcdrpc.RangeResponse:
        """Get the value of a key from etcd."""
        range_request = self._build_get_range_request(key, **kwargs)

        return self._call(self.kvstub.Range, range_request)

    def get(
        self, key: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> Tuple[Optional[bytes], Optional[KVMetadata]]:
        """
        Get the value of a key from etcd.

        example usage:

        .. code-block:: python

            >>> import etcd3
            >>> etcd = etcd3.client()
            >>> etcd.get('/thing/key')
            'hello world'

        :param key: key in etcd to get
        :returns: value of key and metadata
        :rtype: bytes, ``KVMetadata``
        """
        range_response = self.get_response(key, **kwargs)
        if range_response.count < 1:
            return None, None
        else:
            kv = range_response.kvs.pop()
            return kv.value, KVMetadata(kv, range_response.header)

    @_handle_errors
    def get_prefix_response(
        self, key_prefix: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> etcdrpc.RangeResponse:
        """Get a range of keys with a prefix."""
        if any(kwarg in kwargs for kwarg in ("key", "range_end")):
            raise TypeError("Don't use key or range_end with prefix")

        range_request = self._build_get_range_request(
            key=key_prefix,
            range_end=utils.prefix_range_end(utils.to_bytes(key_prefix)),
            **kwargs,
        )

        return self._call(self.kvstub.Range, range_request)

    def get_prefix(
        self, key_prefix: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> Iterator[Tuple[bytes, KVMetadata]]:
        """
        Get a range of keys with a prefix.

        :param key_prefix: first key in range
        :param keys_only: if True, retrieve only the keys, not the values

        :returns: sequence of (value, metadata) tuples
        """
        range_response = self.get_prefix_response(key_prefix, **kwargs)
        return (
            (kv.value, KVMetadata(kv, range_response.header))
            for kv in range_response.kvs
        )

    @_handle_errors
    def get_range_response(
        self,
        range_start: BytesOrStr,
        range_end: BytesOrStr,
        sort_order: SortOrder = None,
        sort_target: SortTarget = "key",
        **kwargs: "Unpack[RangeFilterOptions]",
    ) -> etcdrpc.RangeResponse:
        """Get a range of keys."""
        range_request = self._build_get_range_request(
            key=range_start,
            range_end=range_end,
            sort_order=sort_order,
            sort_target=sort_target,
            **kwargs,
        )

        return self._call(self.kvstub.Range, range_request)

    def get_range(
        self,
        range_start: BytesOrStr,
        range_end: BytesOrStr,
        **kwargs: "Unpack[RangeOptions]",
    ) -> Iterator[Tuple[bytes, KVMetadata]]:
        """
        Get a range of keys.

        :param range_start: first key in range
        :param range_end: last key in range
        :returns: sequence of (value, metadata) tuples
        """
        range_response = self.get_range_response(range_start, range_end, **kwargs)
        for kv in range_response.kvs:
            yield (kv.value, KVMetadata(kv, range_response.header))

    @_handle_errors
    def get_all_response(
        self,
        sort_order: SortOrder = None,
        sort_target: SortTarget = "key",
        keys_only: bool = False,
    ) -> etcdrpc.RangeResponse:
        """Get all keys currently stored in etcd."""
        range_request = self._build_get_range_request(
            key=b"\0",
            range_end=b"\0",
            sort_order=sort_order,
            sort_target=sort_target,
            keys_only=keys_only,
        )

        return self._call(self.kvstub.Range, range_request)

    def get_all(
        self, **kwargs: "Unpack[GetAllOptions]"
    ) -> Iterator[Tuple[bytes, KVMetadata]]:
        """
        Get all keys currently stored in etcd.

        :param keys_only: if True, retrieve only the keys, not the values
        :returns: sequence of (value, metadata) tuples
        """
        range_response = self.get_all_response(**kwargs)
        for kv in range_response.kvs:
            yield (kv.value, KVMetadata(kv, range_response.header))

    def _build_put_request(
        self,
        key: BytesOrStr,
        value: BytesOrStr,
        lease: LeaseLike = None,
        prev_kv: bool = False,
    ) -> etcdrpc.PutRequest:
        put_request = etcdrpc.PutRequest()
        put_request.key = utils.to_bytes(key)
        put_request.value = utils.to_bytes(value)
        put_request.lease = utils.lease_to_id(lease)
        put_request.prev_kv = prev_kv

        return put_request

    @_handle_errors
    def put(
        self,
        key: BytesOrStr,
        value: BytesOrStr,
        lease: LeaseLike = None,
        prev_kv: bool = False,
    ) -> etcdrpc.PutResponse:
        """
        Save a value to etcd.

        Example usage:

        .. code-block:: python

            >>> import etcd3
            >>> etcd = etcd3.client()
            >>> etcd.put('/thing/key', 'hello world')

        :param key: key in etcd to set
        :param value: value to set key to
        :type value: bytes
        :param lease: Lease to associate with this key.
        :type lease: either :class:`.Lease`, or int (ID of lease)
        :param prev_kv: return the previous key-value pair
        :type prev_kv: bool
        :returns: a response containing a header and the prev_kv
        :rtype: :class:`.rpc_pb2.PutResponse`
        """
        put_request = self._build_put_request(key, value, lease=lease, prev_kv=prev_kv)
        return self._call(self.kvstub.Put, put_request)

    @_handle_errors
    def put_if_not_exists(
        self, key: BytesOrStr, value: BytesOrStr, lease: LeaseLike = None
    ) -> bool:
        """
        Atomically puts a value only if the key previously had no value.

        This is the etcdv3 equivalent to setting a key with the etcdv2
        parameter prevExist=false.

        :param key: key in etcd to put
        :param value: value to be written to key
        :type value: bytes
        :param lease: Lease to associate with this key.
        :type lease: either :class:`.Lease`, or int (ID of lease)
        :returns: state of transaction, ``True`` if the put was successful,
                  ``False`` otherwise
        :rtype: bool
        """
        status, _ = self.transaction(
            compare=[self.transactions.create(key) == "0"],
            success=[self.transactions.put(key, value, lease=lease)],
            failure=[],
        )

        return status

    @_handle_errors
    def replace(
        self, key: BytesOrStr, initial_value: BytesOrStr, new_value: BytesOrStr
    ) -> bool:
        """
        Atomically replace the value of a key with a new value.

        This compares the current value of a key, then replaces it with a new
        value if it is equal to a specified value. This operation takes place
        in a transaction.

        :param key: key in etcd to replace
        :param initial_value: old value to replace
        :type initial_value: bytes
        :param new_value: new value of the key
        :type new_value: bytes
        :returns: status of transaction, ``True`` if the replace was
                  successful, ``False`` otherwise
        :rtype: bool
        """
        status, _ = self.transaction(
            compare=[self.transactions.value(key) == initial_value],
            success=[self.transactions.put(key, new_value)],
            failure=[],
        )

        return status

    def _build_delete_request(
        self,
        key: BytesOrStr,
        range_end: Optional[BytesOrStr] = None,
        prev_kv: bool = False,
    ) -> etcdrpc.DeleteRangeRequest:
        delete_request = etcdrpc.DeleteRangeRequest()
        delete_request.key = utils.to_bytes(key)
        delete_request.prev_kv = prev_kv

        if range_end is not None:
            delete_request.range_end = utils.to_bytes(range_end)

        return delete_request

    @overload
    def delete(
        self,
        key: BytesOrStr,
        prev_kv: bool = ...,
        return_response: Literal[False] = ...,
    ) -> bool: ...

    @overload
    def delete(
        self, key: BytesOrStr, prev_kv: bool, return_response: Literal[True]
    ) -> etcdrpc.DeleteRangeResponse: ...

    @overload
    def delete(
        self, key: BytesOrStr, prev_kv: bool = ..., *, return_response: Literal[True]
    ) -> etcdrpc.DeleteRangeResponse: ...

    @_handle_errors
    def delete(
        self, key: BytesOrStr, prev_kv: bool = False, return_response: bool = False
    ) -> Union[bool, etcdrpc.DeleteRangeResponse]:
        """
        Delete a single key in etcd.

        :param key: key in etcd to delete
        :param prev_kv: return the deleted key-value pair
        :type prev_kv: bool
        :param return_response: return the full response
        :type return_response: bool
        :returns: True if the key has been deleted when
                  ``return_response`` is False and a response containing
                  a header, the number of deleted keys and prev_kvs when
                  ``return_response`` is True
        """
        delete_request = self._build_delete_request(key, prev_kv=prev_kv)
        delete_response = self._call(self.kvstub.DeleteRange, delete_request)
        if return_response:
            return delete_response
        return delete_response.deleted >= 1

    @_handle_errors
    def delete_prefix(self, prefix: BytesOrStr) -> etcdrpc.DeleteRangeResponse:
        """Delete a range of keys with a prefix in etcd."""
        delete_request = self._build_delete_request(
            prefix, range_end=utils.prefix_range_end(utils.to_bytes(prefix))
        )
        return self._call(self.kvstub.DeleteRange, delete_request)

    @_handle_errors
    def status(self) -> Status:
        """Get the status of the responding member."""
        status_request = etcdrpc.StatusRequest()
        status_response = self._call(self.maintenancestub.Status, status_request)

        leader: Optional[Member]
        for m in self.members:
            if m.id == status_response.leader:
                leader = m
                break
        else:
            # raise exception?
            leader = None

        return Status(
            status_response.version,
            status_response.dbSize,
            leader,
            status_response.raftIndex,
            status_response.raftTerm,
        )

    @_handle_errors
    def add_watch_callback(
        self,
        key: BytesOrStr,
        callback: WatchCallback,
        **kwargs: "Unpack[WatchOptions]",
    ) -> int:
        """
        Watch a key or range of keys and call a callback on every response.

        If timeout was declared during the client initialization and
        the watch cannot be created during that time the method raises
        a ``WatchTimedOut`` exception.

        :param key: key to watch
        :param callback: callback function

        :returns: watch_id. Later it could be used for cancelling watch.
        """
        try:
            return self.watcher.add_callback(key, callback, **kwargs)
        except queue.Empty:
            raise exceptions.WatchTimedOut() from None

    @_handle_errors
    def add_watch_prefix_callback(
        self,
        key_prefix: BytesOrStr,
        callback: WatchCallback,
        **kwargs: "Unpack[WatchOptions]",
    ) -> int:
        """
        Watch a prefix and call a callback on every response.

        If timeout was declared during the client initialization and
        the watch cannot be created during that time the method raises
        a ``WatchTimedOut`` exception.

        :param key_prefix: prefix to watch
        :param callback: callback function

        :returns: watch_id. Later it could be used for cancelling watch.
        """
        kwargs["range_end"] = utils.prefix_range_end(utils.to_bytes(key_prefix))

        return self.add_watch_callback(key_prefix, callback, **kwargs)

    @_handle_errors
    def watch_response(
        self, key: BytesOrStr, **kwargs: "Unpack[WatchOptions]"
    ) -> ResponsesAndCancel:
        """
        Watch a key.

        Example usage:

        .. code-block:: python
            responses_iterator, cancel = etcd.watch_response('/doot/key')
            for response in responses_iterator:
                print(response)

        :param key: key to watch

        :returns: tuple of ``responses_iterator`` and ``cancel``.
                  Use ``responses_iterator`` to get the watch responses,
                  each of which contains a header and a list of events.
                  Use ``cancel`` to cancel the watch request.
        """
        response_queue: queue.Queue[watch.WatchCallbackArg] = queue.Queue()

        def callback(response: watch.WatchCallbackArg) -> None:
            response_queue.put(response)

        watch_id = self.add_watch_callback(key, callback, **kwargs)
        # The watcher the watch is on: cancel() may run from a finalizer (see
        # below), where taking the lock behind self.watcher could deadlock.
        watcher = self.watcher
        canceled = threading.Event()
        cancel_sent = threading.Event()

        def cancel() -> None:
            canceled.set()
            response_queue.put(None)
            if not cancel_sent.is_set():
                cancel_sent.set()
                watcher.cancel(watch_id)

        def iterator() -> Iterator[WatchResponse]:
            try:
                while not canceled.is_set():
                    response = response_queue.get()
                    if response is None:
                        canceled.set()
                    if isinstance(response, Exception):
                        canceled.set()
                        raise response
                    if not canceled.is_set():
                        yield cast(WatchResponse, response)
            except grpc.RpcError as exc:
                self._manage_grpc_errors(exc)

        responses = iterator()
        # An iterator dropped without calling cancel() would leave the watch
        # open on etcd, its responses piling up in the queue: cancel it when
        # the iterator is garbage collected. (cancel() only posts to the
        # watcher's loop, so it is safe from any thread a collection runs on.)
        weakref.finalize(responses, cancel).atexit = False
        return responses, cancel

    def watch(
        self, key: BytesOrStr, **kwargs: "Unpack[WatchOptions]"
    ) -> EventsAndCancel:
        """
        Watch a key.

        Example usage:

        .. code-block:: python
            events_iterator, cancel = etcd.watch('/doot/key')
            for event in events_iterator:
                print(event)

        :param key: key to watch

        :returns: tuple of ``events_iterator`` and ``cancel``.
                  Use ``events_iterator`` to get the events of key changes
                  and ``cancel`` to cancel the watch request.
        """
        response_iterator, cancel = self.watch_response(key, **kwargs)
        return utils.response_to_event_iterator(response_iterator), cancel

    def watch_prefix_response(
        self, key_prefix: BytesOrStr, **kwargs: "Unpack[WatchOptions]"
    ) -> ResponsesAndCancel:
        """
        Watch a range of keys with a prefix.

        :param key_prefix: prefix to watch

        :returns: tuple of ``responses_iterator`` and ``cancel``.
        """
        kwargs["range_end"] = utils.prefix_range_end(utils.to_bytes(key_prefix))
        return self.watch_response(key_prefix, **kwargs)

    def watch_prefix(
        self, key_prefix: BytesOrStr, **kwargs: "Unpack[WatchOptions]"
    ) -> EventsAndCancel:
        """
        Watch a range of keys with a prefix.

        :param key_prefix: prefix to watch

        :returns: tuple of ``events_iterator`` and ``cancel``.
        """
        kwargs["range_end"] = utils.prefix_range_end(utils.to_bytes(key_prefix))
        return self.watch(key_prefix, **kwargs)

    @_handle_errors
    def watch_once_response(
        self,
        key: BytesOrStr,
        timeout: Optional[float] = None,
        **kwargs: "Unpack[WatchOptions]",
    ) -> WatchResponse:
        """
        Watch a key and stop after the first response.

        If the timeout was specified and response didn't arrive method
        will raise ``WatchTimedOut`` exception.

        :param key: key to watch
        :param timeout: (optional) timeout in seconds.

        :returns: ``WatchResponse``
        """
        response_queue: queue.Queue[watch.WatchCallbackArg] = queue.Queue()

        def callback(response: watch.WatchCallbackArg) -> None:
            response_queue.put(response)

        watch_id = self.add_watch_callback(key, callback, **kwargs)

        try:
            response = response_queue.get(timeout=timeout)
        except queue.Empty:
            raise exceptions.WatchTimedOut() from None
        finally:
            self.cancel_watch(watch_id)

        # The callback is also handed the error that ended the watch (a gRPC
        # error or RevisionCompactedError), or None when the stream closed.
        if isinstance(response, Exception):
            raise response
        if response is None:
            raise exceptions.Etcd3Exception("watch ended before a response arrived")
        return response

    def watch_once(
        self,
        key: BytesOrStr,
        timeout: Optional[float] = None,
        **kwargs: "Unpack[WatchOptions]",
    ) -> Event:
        """
        Watch a key and stop after the first event.

        If the timeout was specified and event didn't arrive method
        will raise ``WatchTimedOut`` exception.

        :param key: key to watch
        :param timeout: (optional) timeout in seconds.

        :returns: ``Event``
        """
        response = self.watch_once_response(key, timeout=timeout, **kwargs)
        return response.events[0]

    def watch_prefix_once_response(
        self,
        key_prefix: BytesOrStr,
        timeout: Optional[float] = None,
        **kwargs: "Unpack[WatchOptions]",
    ) -> WatchResponse:
        """
        Watch a range of keys with a prefix and stop after the first response.

        If the timeout was specified and response didn't arrive method
        will raise ``WatchTimedOut`` exception.
        """
        kwargs["range_end"] = utils.prefix_range_end(utils.to_bytes(key_prefix))
        return self.watch_once_response(key_prefix, timeout=timeout, **kwargs)

    def watch_prefix_once(
        self,
        key_prefix: BytesOrStr,
        timeout: Optional[float] = None,
        **kwargs: "Unpack[WatchOptions]",
    ) -> Event:
        """
        Watch a range of keys with a prefix and stop after the first event.

        If the timeout was specified and event didn't arrive method
        will raise ``WatchTimedOut`` exception.
        """
        kwargs["range_end"] = utils.prefix_range_end(utils.to_bytes(key_prefix))
        return self.watch_once(key_prefix, timeout=timeout, **kwargs)

    @_handle_errors
    def cancel_watch(self, watch_id: int) -> None:
        """
        Stop watching a key or range of keys.

        :param watch_id: watch_id returned by ``add_watch_callback`` method
        """
        self.watcher.cancel(watch_id)

    def _ops_to_requests(
        self, ops: Optional[Iterable[transactions.Op]]
    ) -> List[etcdrpc.RequestOp]:
        """
        Return a list of grpc requests.

        Returns list from an input list of etcd3.transactions.{Put, Get,
        Delete, Txn} objects.
        """
        request_ops: List[etcdrpc.RequestOp] = []
        for op in ops if ops is not None else ():
            if isinstance(op, transactions.Put):
                put = self._build_put_request(op.key, op.value, op.lease, op.prev_kv)
                request_ops.append(etcdrpc.RequestOp(request_put=put))

            elif isinstance(op, transactions.Get):
                get = self._build_get_range_request(op.key, op.range_end)
                request_ops.append(etcdrpc.RequestOp(request_range=get))

            elif isinstance(op, transactions.Delete):
                delete = self._build_delete_request(op.key, op.range_end, op.prev_kv)
                request_ops.append(etcdrpc.RequestOp(request_delete_range=delete))

            elif isinstance(op, transactions.Txn):
                txn = etcdrpc.TxnRequest(
                    compare=[c.build_message() for c in op.compare],
                    success=self._ops_to_requests(op.success),
                    failure=self._ops_to_requests(op.failure),
                )
                request_ops.append(etcdrpc.RequestOp(request_txn=txn))

            else:
                raise Exception(f"Unknown request class {op.__class__}")
        return request_ops

    @_handle_errors
    def transaction(
        self,
        compare: Iterable[transactions.BaseCompare],
        success: Optional[Iterable[transactions.Op]] = None,
        failure: Optional[Iterable[transactions.Op]] = None,
    ) -> Tuple[bool, List[TxnResponseItem]]:
        """
        Perform a transaction.

        Example usage:

        .. code-block:: python

            etcd.transaction(
                compare=[
                    etcd.transactions.value('/doot/testing') == 'doot',
                    etcd.transactions.version('/doot/testing') > 0,
                ],
                success=[
                    etcd.transactions.put('/doot/testing', 'success'),
                ],
                failure=[
                    etcd.transactions.put('/doot/testing', 'failure'),
                ]
            )

        :param compare: A list of comparisons to make
        :param success: A list of operations to perform if all the comparisons
                        are true
        :param failure: A list of operations to perform if any of the
                        comparisons are false
        :return: A tuple of (operation status, responses)
        """
        transaction_request = etcdrpc.TxnRequest(
            compare=[c.build_message() for c in compare],
            success=self._ops_to_requests(success),
            failure=self._ops_to_requests(failure),
        )
        txn_response = self._call(self.kvstub.Txn, transaction_request)

        responses: List[TxnResponseItem] = []
        for response in txn_response.responses:
            response_type = response.WhichOneof("response")
            if response_type in [
                "response_put",
                "response_delete_range",
                "response_txn",
            ]:
                responses.append(response)

            elif response_type == "response_range":
                range_kvs: List[Tuple[bytes, KVMetadata]] = []
                for kv in response.response_range.kvs:
                    range_kvs.append((kv.value, KVMetadata(kv, txn_response.header)))

                responses.append(range_kvs)

        return txn_response.succeeded, responses

    @_handle_errors
    def lease(self, ttl: int, lease_id: Optional[int] = None) -> leases.Lease:
        """
        Create a new lease.

        All keys attached to this lease will be expired and deleted if the
        lease expires. A lease can be sent keep alive messages to refresh the
        ttl.

        :param ttl: Requested time to live
        :param lease_id: Requested ID for the lease

        :returns: new lease
        :rtype: :class:`.Lease`
        """
        lease_grant_request = etcdrpc.LeaseGrantRequest(TTL=ttl, ID=lease_id)
        lease_grant_response = self._call(
            self.leasestub.LeaseGrant, lease_grant_request
        )
        return leases.Lease(
            lease_id=lease_grant_response.ID,
            ttl=lease_grant_response.TTL,
            etcd_client=self,
        )

    @_handle_errors
    def revoke_lease(self, lease_id: int) -> None:
        """
        Revoke a lease.

        :param lease_id: ID of the lease to revoke.
        """
        lease_revoke_request = etcdrpc.LeaseRevokeRequest(ID=lease_id)
        self._call(self.leasestub.LeaseRevoke, lease_revoke_request)

    @_handle_generator_errors
    def refresh_lease(self, lease_id: int) -> Iterator[etcdrpc.LeaseKeepAliveResponse]:
        keep_alive_request = etcdrpc.LeaseKeepAliveRequest(ID=lease_id)
        yield from self._call_stream(lambda: self._keep_alive_once(keep_alive_request))

    def _keep_alive_once(
        self, request: etcdrpc.LeaseKeepAliveRequest
    ) -> List[etcdrpc.LeaseKeepAliveResponse]:
        """Send one keep-alive and return its response.

        The request stream stays open until the response arrives: closing it
        right after the request makes grpc-proxy cancel the call before it
        answers ("context canceled"). The call is then cancelled, since etcd
        keeps a keep-alive stream open for more requests.
        """
        answered = threading.Event()

        def requests() -> Iterator[etcdrpc.LeaseKeepAliveRequest]:
            yield request
            answered.wait()

        call = self.leasestub.LeaseKeepAlive(
            requests(),
            self.timeout,
            credentials=self.call_credentials,
            metadata=self.metadata,
        )
        try:
            for response in call:
                return [response]
            return []
        finally:
            answered.set()
            call.cancel()

    @_handle_errors
    def get_lease_info(self, lease_id: int) -> etcdrpc.LeaseTimeToLiveResponse:
        # only available in etcd v3.1.0 and later
        ttl_request = etcdrpc.LeaseTimeToLiveRequest(ID=lease_id, keys=True)
        return self._call(self.leasestub.LeaseTimeToLive, ttl_request)

    @_handle_errors
    def lock(
        self, name: str, ttl: int = 60, timeout: Optional[float] = 10
    ) -> locks.Lock:
        """
        Create a new lock.

        :param name: name of the lock
        :type name: string
        :param ttl: length of time for the lock to live for in seconds. The
                    lock will be released after this time elapses, unless
                    refreshed
        :type ttl: int
        :param timeout: how long ``with lock:`` waits for the holder to
                        release the lock, in seconds; ``None`` waits forever.
                        Raises :class:`.LockTimedOut` if not acquired in time.
                        Each request to etcd is bounded by the client's
                        timeout instead
        :type timeout: float or None
        :returns: new lock
        :rtype: :class:`.Lock`
        """
        return locks.Lock(name, ttl=ttl, etcd_client=self, timeout=timeout)

    @_handle_errors
    def add_member(self, urls: List[str]) -> Member:
        """
        Add a member into the cluster.

        :returns: new member
        :rtype: :class:`.Member`
        """
        member_add_request = etcdrpc.MemberAddRequest(peerURLs=urls)

        member_add_response = self._call(self.clusterstub.MemberAdd, member_add_request)

        member = member_add_response.member
        return Member(
            member.ID,
            member.name,
            list(member.peerURLs),
            list(member.clientURLs),
            etcd_client=self,
        )

    @_handle_errors
    def remove_member(self, member_id: int) -> None:
        """
        Remove an existing member from the cluster.

        :param member_id: ID of the member to remove
        """
        member_rm_request = etcdrpc.MemberRemoveRequest(ID=member_id)
        self._call(self.clusterstub.MemberRemove, member_rm_request)

    @_handle_errors
    def update_member(self, member_id: int, peer_urls: List[str]) -> None:
        """
        Update the configuration of an existing member in the cluster.

        :param member_id: ID of the member to update
        :param peer_urls: new list of peer urls the member will use to
                          communicate with the cluster
        """
        member_update_request = etcdrpc.MemberUpdateRequest(
            ID=member_id, peerURLs=peer_urls
        )
        self._call(self.clusterstub.MemberUpdate, member_update_request)

    @property
    def members(self) -> Iterator[Member]:
        """
        List of all members associated with the cluster.

        :type: sequence of :class:`.Member`

        """
        member_list_request = etcdrpc.MemberListRequest()
        member_list_response = self._call(
            self.clusterstub.MemberList, member_list_request
        )

        for member in member_list_response.members:
            yield Member(
                member.ID,
                member.name,
                list(member.peerURLs),
                list(member.clientURLs),
                etcd_client=self,
            )

    @_handle_errors
    def compact(self, revision: int, physical: bool = False) -> None:
        """
        Compact the event history in etcd up to a given revision.

        All superseded keys with a revision less than the compaction revision
        will be removed.

        :param revision: revision for the compaction operation
        :param physical: if set to True, the request will wait until the
                         compaction is physically applied to the local database
                         such that compacted entries are totally removed from
                         the backend database
        """
        compact_request = etcdrpc.CompactionRequest(
            revision=revision, physical=physical
        )
        self._call(self.kvstub.Compact, compact_request)

    @_handle_errors
    def defragment(self) -> None:
        """Defragment a member's backend database to recover storage space."""
        defrag_request = etcdrpc.DefragmentRequest()
        self._call(self.maintenancestub.Defragment, defrag_request)

    @_handle_errors
    def hash(self) -> int:
        """
        Return the hash of the local KV state.

        :returns: kv state hash
        :rtype: int
        """
        hash_request = etcdrpc.HashRequest()
        return self._call(self.maintenancestub.Hash, hash_request).hash

    def _build_alarm_request(
        self,
        alarm_action: Literal["get", "activate", "deactivate"],
        member_id: int,
        alarm_type: Literal["none", "no space"],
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

    @_handle_errors
    def create_alarm(self, member_id: int = 0) -> List[Alarm]:
        """Create an alarm.

        If no member id is given, the alarm is activated for all the
        members of the cluster. Only the `no space` alarm can be raised.

        :param member_id: The cluster member id to create an alarm to.
                          If 0, the alarm is created for all the members
                          of the cluster.
        :returns: list of :class:`.Alarm`
        """
        alarm_request = self._build_alarm_request("activate", member_id, "no space")
        alarm_response = self._call(self.maintenancestub.Alarm, alarm_request)

        return [Alarm(alarm.alarm, alarm.memberID) for alarm in alarm_response.alarms]

    @_handle_errors
    def list_alarms(
        self, member_id: int = 0, alarm_type: Literal["none", "no space"] = "none"
    ) -> Iterator[Alarm]:
        """List the activated alarms.

        :param member_id:
        :param alarm_type: The cluster member id to create an alarm to.
                           If 0, the alarm is created for all the members
                           of the cluster.
        :returns: sequence of :class:`.Alarm`
        """
        alarm_request = self._build_alarm_request("get", member_id, alarm_type)
        alarm_response = self._call(self.maintenancestub.Alarm, alarm_request)

        for alarm in alarm_response.alarms:
            yield Alarm(alarm.alarm, alarm.memberID)

    @_handle_errors
    def disarm_alarm(self, member_id: int = 0) -> List[Alarm]:
        """Cancel an alarm.

        :param member_id: The cluster member id to cancel an alarm.
                          If 0, the alarm is canceled for all the members
                          of the cluster.
        :returns: List of :class:`.Alarm`
        """
        alarm_request = self._build_alarm_request("deactivate", member_id, "no space")
        alarm_response = self._call(self.maintenancestub.Alarm, alarm_request)

        return [Alarm(alarm.alarm, alarm.memberID) for alarm in alarm_response.alarms]

    @_handle_errors
    def snapshot(self, file_obj: IO[bytes]) -> None:
        """Take a snapshot of the database.

        :param file_obj: A file-like object to write the database contents in.
        """
        snapshot_request = etcdrpc.SnapshotRequest()
        snapshot_response = self._call_stream(
            lambda: self.maintenancestub.Snapshot(
                snapshot_request,
                self.timeout,
                credentials=self.call_credentials,
                metadata=self.metadata,
            )
        )

        for response in snapshot_response:
            file_obj.write(response.blob)


class Etcd3Client(MultiEndpointEtcd3Client):
    """
    etcd v3 API client.

    :param host: Host to connect to, 'localhost' if not specified
    :type host: str, optional
    :param port: Port to connect to on host, 2379 if not specified
    :type port: int, optional
    :param ca_cert: Filesystem path of etcd CA certificate
    :type ca_cert: str or os.PathLike, optional
    :param cert_key: Filesystem path of client key
    :type cert_key: str or os.PathLike, optional
    :param cert_cert: Filesystem path of client certificate
    :type cert_cert: str or os.PathLike, optional
    :param timeout: Timeout for all RPC in seconds
    :type timeout: int or float, optional
    :param user: Username for authentication
    :type user: str, optional
    :param password: Password for authentication
    :type password: str, optional
    :param grpc_options: Additional gRPC channel options, as (key, value)
                         pairs, e.g. ``[("grpc.max_receive_message_length", n)]``
    :type grpc_options: sequence of tuples, optional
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
        # Step 1: verify credentials
        cert_params = [c is not None for c in (cert_cert, cert_key)]
        credentials: Optional[grpc.ChannelCredentials]
        if ca_cert is not None:
            if all(cert_params):
                credentials = self.get_secure_creds(ca_cert, cert_key, cert_cert)
                self.uses_secure_channel = True
            elif any(cert_params):
                # some of the cert parameters are set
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

        # Step 2: create Endpoint
        ep = Endpoint(
            host,
            port,
            secure=self.uses_secure_channel,
            creds=credentials,
            opts=grpc_options,
        )

        super().__init__(endpoints=[ep], timeout=timeout, user=user, password=password)


def client(
    host: str = "localhost",
    port: int = 2379,
    ca_cert: Optional[PathLike] = None,
    cert_key: Optional[PathLike] = None,
    cert_cert: Optional[PathLike] = None,
    timeout: Optional[float] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    grpc_options: GrpcOptions = None,
) -> Etcd3Client:
    """Return an instance of an Etcd3Client."""
    return Etcd3Client(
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
