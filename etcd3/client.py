import functools
import queue
import random
import threading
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
    Tuple,
    TypeVar,
    Union,
    cast,
    overload,
)

import grpc
import grpc._channel

from . import _common, etcdrpc, exceptions, leases, locks, transactions, utils, watch
from ._common import Alarm as Alarm
from ._common import Endpoint as Endpoint
from ._common import (
    EtcdTokenCallCredentials as EtcdTokenCallCredentials,
)
from ._common import (
    GetAllOptions,
    GrpcOptions,
    PathLike,
    RangeFilterOptions,
    RangeOptions,
    SortOrder,
    SortTarget,
    TxnResponseItem,
)
from ._common import KVMetadata as KVMetadata
from ._common import Status as Status
from ._common import Transactions as Transactions
from .events import Event
from .members import Member
from .utils import BytesOrStr, LeaseLike
from .watch import WatchCallback, WatchOptions, WatchResponse

if TYPE_CHECKING:
    from typing_extensions import Unpack

#: Iterator of watch events and a function cancelling the watch.
EventsAndCancel = Tuple[Iterator[Event], Callable[[], None]]
#: Iterator of watch responses and a function cancelling the watch.
ResponsesAndCancel = Tuple[Iterator[WatchResponse], Callable[[], None]]
_F = TypeVar("_F", bound=Callable[..., Any])
_S = TypeVar("_S")
_R = TypeVar("_R")
_C = TypeVar("_C", bound="MultiEndpointEtcd3Client")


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
        self.metadata, self.call_credentials = _common.token_auth(
            resp.token, self.endpoints.values()
        )

    def _renew_expired_token(self, exc: grpc.RpcError) -> bool:
        """Re-authenticate if `exc` says the auth token is no longer valid.

        etcd drops a simple token after --auth-token-ttl without use, and a
        JWT token at its expiry. Returns whether a new token was obtained, so
        the failed call can be retried.
        """
        if self._user is None or self._password is None:
            return False
        if not _common.is_expired_token_rpc_error(exc):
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
        """What each watch stream, including a reconnect, is opened with."""
        return etcdrpc.WatchStub(self.channel), self.call_credentials, self.metadata

    def _on_watch_stream_error(self, err: Exception) -> None:
        """Fail over to another endpoint when the watch stream broke on one."""
        if not self.failover or not isinstance(err, grpc.RpcError):
            return
        if err.code() in _common.FAILED_EP_CODES:
            self.endpoint_in_use.fail()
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
        """The endpoint to use (see _common.select_endpoint)."""
        label = _common.select_endpoint(
            self.endpoints, self._current_endpoint_label, self.failover
        )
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
        return _common.secure_creds(ca_cert, cert_key, cert_cert)

    def _manage_grpc_errors(self, exc: grpc.RpcError) -> NoReturn:
        if exc.code() in _common.FAILED_EP_CODES:
            # This sets the current node to failed.
            # If others are available, they will be used on
            # subsequent requests.
            self.endpoint_in_use.fail()
            self._clear_old_stubs()
        mapped = _common.mapped_error(exc)
        if mapped is None:
            raise
        raise mapped from exc

    @_handle_errors
    def get_response(
        self, key: BytesOrStr, **kwargs: "Unpack[RangeOptions]"
    ) -> etcdrpc.RangeResponse:
        """Get the value of a key from etcd."""
        range_request = _common.build_range_request(key, **kwargs)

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

        range_request = _common.build_range_request(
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
        range_request = _common.build_range_request(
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
        range_request = _common.build_range_request(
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
        put_request = _common.build_put_request(
            key, value, lease=lease, prev_kv=prev_kv
        )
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
        delete_request = _common.build_delete_request(key, prev_kv=prev_kv)
        delete_response = self._call(self.kvstub.DeleteRange, delete_request)
        if return_response:
            return delete_response
        return delete_response.deleted >= 1

    @_handle_errors
    def delete_prefix(self, prefix: BytesOrStr) -> etcdrpc.DeleteRangeResponse:
        """Delete a range of keys with a prefix in etcd."""
        delete_request = _common.build_delete_request(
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
        # The watcher the watch is on, taken now: the finalizer below must not
        # take the lock behind self.watcher.
        watcher = self.watcher
        canceled = threading.Event()

        def cancel() -> None:
            canceled.set()
            response_queue.put(None)
            watcher.cancel(watch_id)  # a second cancel is harmless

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
        # the iterator is garbage collected. A collection can run on any
        # thread, holding any lock (even one of the queues here), so the
        # finalizer only calls Watcher.cancel(), which takes no lock.
        weakref.finalize(responses, watcher.cancel, watch_id).atexit = False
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
        transaction_request = _common.build_txn_request(compare, success, failure)
        txn_response = self._call(self.kvstub.Txn, transaction_request)
        return _common.txn_result(txn_response)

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
        yield from self._keep_alive_once(keep_alive_request)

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
        alarm_request = _common.build_alarm_request("activate", member_id, "no space")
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
        alarm_request = _common.build_alarm_request("get", member_id, alarm_type)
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
        alarm_request = _common.build_alarm_request("deactivate", member_id, "no space")
        alarm_response = self._call(self.maintenancestub.Alarm, alarm_request)

        return [Alarm(alarm.alarm, alarm.memberID) for alarm in alarm_response.alarms]

    @_handle_errors
    def snapshot(self, file_obj: IO[bytes]) -> None:
        """Take a snapshot of the database.

        :param file_obj: A file-like object to write the database contents in.
        """
        snapshot_request = etcdrpc.SnapshotRequest()
        snapshot_response = self.maintenancestub.Snapshot(
            snapshot_request,
            self.timeout,
            credentials=self.call_credentials,
            metadata=self.metadata,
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
