import collections
import itertools
import logging
import queue
import threading
import time
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Deque,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    TypedDict,
    Union,
)

import grpc

from . import etcdrpc, events, exceptions, utils
from .utils import BytesOrStr

if TYPE_CHECKING:
    from .client import MultiEndpointEtcd3Client


class WatchOptions(TypedDict, total=False):
    """Keyword arguments accepted by the watch methods."""

    range_end: Optional[BytesOrStr]
    start_revision: Optional[int]
    progress_notify: bool
    filters: Optional[Iterable["etcdrpc.WatchCreateRequest.FilterType"]]
    prev_kv: bool


_log = logging.getLogger(__name__)

#: Seconds close() waits for the watch threads to end.
_CLOSE_WAIT = 1.0

#: What a watch callback receives: a `WatchResponse`, or the error (gRPC
#: error, :class:`.RevisionCompactedError`) that ended the watch, or None when
#: the watch stream ended without an error.
WatchCallbackArg = Union["WatchResponse", Exception, None]
WatchCallback = Callable[[WatchCallbackArg], Any]
Metadata = Optional[Tuple[Tuple[str, Union[str, bytes]], ...]]


class Watch:
    def __init__(
        self,
        watch_id: int,
        iterator: Optional[Iterator[Any]] = None,
        etcd_client: Optional["MultiEndpointEtcd3Client"] = None,
    ) -> None:
        self.watch_id = watch_id
        self.etcd_client = etcd_client
        self.iterator = iterator  # type: ignore[method-assign,assignment]

    def cancel(self) -> None:
        if self.etcd_client is not None:
            self.etcd_client.cancel_watch(self.watch_id)

    def iterator(self) -> Iterator[Any]:
        if self.iterator is not None:
            return self.iterator  # type: ignore[return-value]

        raise ValueError("Undefined iterator")


#: gRPC codes after which a broken watch stream is reopened.
_RETRYABLE_CODES = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.UNKNOWN,
        grpc.StatusCode.CANCELLED,
        grpc.StatusCode.ABORTED,
    }
)

#: Errors etcd returns for an auth token it no longer accepts, with their gRPC
#: codes: a simple token unused for --auth-token-ttl, or a JWT past its expiry,
#: is invalid; a JWT issued before an auth change (a role edit, say) carries an
#: old auth revision.
_EXPIRED_TOKEN_ERRORS = (
    (grpc.StatusCode.UNAUTHENTICATED, "etcdserver: invalid auth token"),
    (grpc.StatusCode.INVALID_ARGUMENT, "etcdserver: revision of auth store is old"),
)

_INITIAL_BACKOFF = 0.1


def is_expired_token_error(message: str) -> bool:
    """Whether a watch cancel reason says the auth token is no longer valid."""
    # A cancel reason wraps the error ("rpc error: code = Unauthenticated
    # desc = etcdserver: invalid auth token"), so match on the etcd error text.
    return any(text in message for _, text in _EXPIRED_TOKEN_ERRORS)


def is_expired_token_rpc_error(err: BaseException) -> bool:
    """Whether a gRPC error says the auth token is no longer valid.

    Matched on the code and message together: other INVALID_ARGUMENT errors
    must not trigger re-authentication.
    """
    if not isinstance(err, grpc.RpcError):
        return False
    code = err.code() if callable(getattr(err, "code", None)) else None
    details = err.details() if callable(getattr(err, "details", None)) else None
    return any(
        code == expected_code and details == text
        for expected_code, text in _EXPIRED_TOKEN_ERRORS
    )


#: The stub, call credentials and metadata to open a watch stream with.
StreamArgs = Tuple[etcdrpc.WatchStub, Optional[grpc.CallCredentials], "Metadata"]
StreamFactory = Callable[[], StreamArgs]


class Watcher:
    """Runs all watches of a client over one gRPC stream.

    When the stream breaks on a transient error, it is reopened and every
    watch is re-created from the revision after the last one it delivered, so
    callbacks see neither gaps nor duplicates. The ids returned by
    :meth:`add_callback` stay valid across reconnects.

    All watch state belongs to one event-loop thread (see `_WatchLoop`);
    the methods here only post commands to it and wait for the answer.
    Callbacks run in order on a separate thread, so a callback may add or
    cancel watches.
    """

    def __init__(
        self,
        watchstub: etcdrpc.WatchStub,
        timeout: Optional[float] = None,
        call_credentials: Optional[grpc.CallCredentials] = None,
        metadata: Metadata = None,
        stream_factory: Optional[StreamFactory] = None,
        renew_token: Optional[Callable[[], bool]] = None,
        reconnect: bool = True,
        max_backoff: float = 5.0,
        on_stream_error: Optional[Callable[[Exception], None]] = None,
    ) -> None:
        """
        :param stream_factory: called before opening each stream to get the
            stub, credentials and metadata to use, so a reconnect can pick
            another endpoint or a new token; defaults to the fixed values
        :param renew_token: called when etcd refuses the stream's auth token;
            returns whether a new token was obtained
        :param reconnect: reopen a broken stream and resume the watches,
            instead of ending them with the error
        :param max_backoff: longest wait between reconnect attempts, seconds
        :param on_stream_error: told of each error that broke the stream,
            e.g. to mark the endpoint failed
        """
        self.timeout = timeout
        self._watch_stub = watchstub
        self._credentials = call_credentials
        self._metadata = metadata
        self._stream_factory = stream_factory
        self._renew_token = renew_token
        self.reconnect = reconnect
        self.max_backoff = max_backoff
        self._on_stream_error = on_stream_error

        # Guards only which loop is current, never watch state.
        self._life = threading.Lock()
        self._loop: Optional[_WatchLoop] = None
        self._ids = itertools.count(1)
        # Ids of watches the caller cancelled that the loop has not yet
        # handled: the dispatcher drops their queued responses at once, so a
        # callback cancelling its own watch gets no response after it.
        self._cancelled_ids: Set[int] = set()

    def _create_watch_request(
        self,
        key: BytesOrStr,
        range_end: Optional[BytesOrStr] = None,
        start_revision: Optional[int] = None,
        progress_notify: bool = False,
        filters: Optional[Iterable["etcdrpc.WatchCreateRequest.FilterType"]] = None,
        prev_kv: bool = False,
    ) -> etcdrpc.WatchRequest:
        create_watch = etcdrpc.WatchCreateRequest()
        create_watch.key = utils.to_bytes(key)
        if range_end is not None:
            create_watch.range_end = utils.to_bytes(range_end)
        if start_revision is not None:
            create_watch.start_revision = start_revision
        if progress_notify:
            create_watch.progress_notify = progress_notify
        if filters is not None:
            create_watch.filters.extend(filters)
        if prev_kv:
            create_watch.prev_kv = prev_kv
        return etcdrpc.WatchRequest(create_request=create_watch)

    def add_callback(
        self,
        key: BytesOrStr,
        callback: WatchCallback,
        range_end: Optional[BytesOrStr] = None,
        start_revision: Optional[int] = None,
        progress_notify: bool = False,
        filters: Optional[Iterable["etcdrpc.WatchCreateRequest.FilterType"]] = None,
        prev_kv: bool = False,
    ) -> int:
        """Create a watch and return its id.

        :raises WatchTimedOut: if etcd does not create it within the
            watcher's timeout
        """
        rq = self._create_watch_request(
            key,
            range_end=range_end,
            start_revision=start_revision,
            progress_notify=progress_notify,
            filters=filters,
            prev_kv=prev_kv,
        )
        future = _Future()
        with self._life:
            if self._loop is None:
                self._loop = _WatchLoop(self)
                self._loop.start()
            loop = self._loop
            watch = _Watch(next(self._ids), rq.create_request, callback)
            # Posted under the lock (see _post), so a close() cannot slip in
            # between and leave the add on a loop that has stopped reading.
            loop.post("add", watch, future)

        try:
            created = future.wait(self.timeout)
        except BaseException:
            # Interrupted (KeyboardInterrupt, say): etcd may still create the
            # watch, which nobody could then cancel. The loop cancels it.
            loop.post("abandon", watch)
            raise
        if not created:
            # etcd may still create it: the loop then cancels it.
            loop.post("abandon", watch)
            raise exceptions.WatchTimedOut()
        if future.err is not None:
            raise future.err
        return watch.id

    def cancel(self, watch_id: int) -> None:
        # Lock-free: it also runs from a garbage-collection finalizer (see
        # the client's watch_response), on whatever thread, holding whatever
        # lock. The loop's queue is a SimpleQueue, whose put() is reentrant;
        # a cancel posted to a loop that has since closed is never read, and
        # need not be.
        self._cancelled_ids.add(watch_id)
        loop = self._loop
        if loop is not None:
            loop.post("cancel", watch_id)

    def restart(self) -> None:
        """Reopen the stream, re-creating every watch on the new one."""
        self._post("restart")

    def is_idle(self) -> bool:
        """Whether no watch is registered on this watcher."""
        future = _Future()
        with self._life:
            if self._loop is None:
                return True
            self._loop.post("idle", future)
        future.wait(None)
        return bool(future.value)

    def close(self) -> None:
        """End every watch, handing their callbacks None.

        A later :meth:`add_callback` starts over with a new stream.
        """
        with self._life:
            loop, self._loop = self._loop, None
            if loop is not None:
                loop.post("close")
        # Wait for the loop to stop its stream, as the Go client's Close()
        # does: a stream still running when the interpreter exits can hang
        # the exit (gRPC finalizes the call under a lock its reader thread
        # may hold). Not from a callback's thread: the loop never waits on it.
        if loop is not None and loop is not threading.current_thread():
            loop.join(2 * _CLOSE_WAIT)

    def _post(self, kind: str, *args: Any) -> None:
        # Choosing the loop and posting to it happen under one lock, as does
        # close(): a command is then either queued before the loop's "close"
        # (and handled, or failed by the shutdown) or goes to the next loop,
        # never onto a loop that has stopped reading. post() never blocks.
        with self._life:
            if self._loop is not None:
                self._loop.post(kind, *args)


class _Future:
    """The answer to a command, set by the loop thread."""

    def __init__(self) -> None:
        self._done = threading.Event()
        self.value: Any = None
        self.err: Optional[Exception] = None

    def set(self, value: Any = None, err: Optional[Exception] = None) -> None:
        self.value = value
        self.err = err
        self._done.set()

    def wait(self, timeout: Optional[float]) -> bool:
        return self._done.wait(timeout)


class _Watch:
    """A watch the caller holds, kept across stream reconnects."""

    def __init__(
        self,
        watch_id: int,
        request: etcdrpc.WatchCreateRequest,
        callback: WatchCallback,
    ) -> None:
        self.id = watch_id
        self.request = request
        self.callback = callback
        # Its id on the current stream; None until etcd created it there.
        self.server_id: Optional[int] = None
        # The revision to (re-)create it from; 0 means "from now".
        self.next_revision = request.start_revision
        # Set by the loop when the caller cancels it; the dispatcher then
        # drops its responses still queued.
        self.cancelled = False

    def create_request(self) -> etcdrpc.WatchRequest:
        create = etcdrpc.WatchCreateRequest()
        create.CopyFrom(self.request)
        create.start_revision = self.next_revision
        return etcdrpc.WatchRequest(create_request=create)


class _Create:
    """A create waiting for a stream, or sent and not answered yet."""

    def __init__(self, watch: _Watch, future: Optional[_Future]) -> None:
        self.watch = watch
        # The caller waiting for it; None when re-creating an existing watch
        # on a new stream.
        self.future = future
        # The caller gave up, or cancelled the watch: cancel it once created.
        self.abandoned = False


class _Stream:
    def __init__(
        self,
        generation: int,
        call: Any,
        requests: "queue.Queue[Optional[etcdrpc.WatchRequest]]",
    ) -> None:
        self.generation = generation
        self.call = call
        self.requests = requests


class _Dispatcher:
    """Runs callbacks in order on their own thread."""

    def __init__(self, name: str, cancelled_ids: Set[int]) -> None:
        self._cancelled_ids = cancelled_ids
        # Unbounded, as in the Go client: bounding it would mean dropping
        # responses or stalling every watch of the stream on a slow callback.
        self._queue: queue.Queue[Optional[Tuple[_Watch, WatchCallbackArg]]] = (
            queue.Queue()
        )
        threading.Thread(target=self._run, name=name, daemon=True).start()

    def dispatch(self, watch: _Watch, arg: WatchCallbackArg) -> None:
        self._queue.put((watch, arg))

    def stop(self) -> None:
        """Stop once the callbacks already dispatched have run."""
        self._queue.put(None)

    def _run(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                return
            watch, arg = item
            if watch.cancelled or watch.id in self._cancelled_ids:
                # Queued before the caller cancelled the watch.
                continue
            _safe_callback(watch.callback, arg)


class _WatchLoop(threading.Thread):
    """The one thread owning every piece of watch state.

    Everything that changes the state is an event on `self._events`: the
    callers' commands, each stream's responses and end (posted by that
    stream's reader thread, tagged with the stream's generation), and the
    reconnect timer (the queue's get timeout). Events are handled one at a
    time, so no state is shared and no lock is needed; events from a stream
    that has since been replaced carry an old generation and are dropped.
    """

    def __init__(self, watcher: Watcher) -> None:
        super().__init__(name=f"etcd3_watch_{id(self):x}", daemon=True)
        self._w = watcher
        # A SimpleQueue: Watcher.cancel() posts from GC finalizers too.
        self._events: queue.SimpleQueue[Tuple[Any, ...]] = queue.SimpleQueue()
        self._dispatcher = _Dispatcher(
            f"etcd3_watch_callbacks_{id(self):x}", watcher._cancelled_ids
        )

        # Created watches by caller id, and by id on the current stream.
        self._watches: Dict[int, _Watch] = {}
        self._by_server_id: Dict[int, _Watch] = {}
        # Callers' creates waiting for a stream.
        self._waiting: List[_Create] = []
        # Creates sent on the current stream, in order: etcd answers them so.
        self._sent: Deque[_Create] = collections.deque()
        self._stream: Optional[_Stream] = None
        self._generation = 0
        self._reconnect_at: Optional[float] = None
        self._backoff = _INITIAL_BACKOFF
        # A new token was got and no create has succeeded with it yet.
        self._token_renewed = False
        # Reader threads of the streams, joined on shutdown.
        self._readers: List[threading.Thread] = []

    def post(self, kind: str, *args: Any) -> None:
        self._events.put((kind, *args))

    def run(self) -> None:
        while True:
            timeout = None
            if self._reconnect_at is not None:
                timeout = max(0.0, self._reconnect_at - time.monotonic())
            try:
                kind, *args = self._events.get(timeout=timeout)
            except queue.Empty:
                self._reconnect_at = None
                if self._stream is None:
                    self._open_stream()
                continue
            if kind == "close":
                self._shut_down()
                return
            try:
                getattr(self, "_on_" + kind)(*args)
            except Exception as err:
                # A bug here must not leave watches silently dead.
                _log.exception("etcd watch loop failed on %s", kind)
                self._fail_all(err)

    # Commands from callers.

    def _on_add(self, watch: _Watch, future: _Future) -> None:
        self._waiting.append(_Create(watch, future))
        if self._stream is not None:
            self._send_waiting()
        elif self._reconnect_at is None:
            self._open_stream()

    def _on_abandon(self, watch: _Watch) -> None:
        watch.cancelled = True
        for create in self._waiting:
            if create.watch is watch:
                self._waiting.remove(create)
                return
        if watch.id in self._watches:
            self._drop(watch)
            return
        for create in self._sent:
            if create.watch is watch:
                create.abandoned = True

    def _on_cancel(self, watch_id: int) -> None:
        watch = self._watches.get(watch_id)
        if watch is not None:
            watch.cancelled = True
            self._drop(watch)
        # Marked on the watch now (in that order: no gap for the dispatcher).
        self._w._cancelled_ids.discard(watch_id)

    def _on_restart(self) -> None:
        self._stop_stream()
        if self._watches or self._waiting:
            self._open_stream()

    def _on_idle(self, future: _Future) -> None:
        busy = (
            self._watches
            or self._waiting
            or any(not create.abandoned for create in self._sent)
        )
        future.set(value=not busy)

    # Events from streams.

    def _on_response(self, generation: int, rs: etcdrpc.WatchResponse) -> None:
        if self._stream is None or generation != self._stream.generation:
            return
        self._backoff = _INITIAL_BACKOFF
        if rs.created:
            self._on_created(rs)
            return

        watch = self._by_server_id.get(rs.watch_id)
        if watch is None:
            # A leftover from a cancelled watch.
            return

        if rs.compact_revision != 0:
            self._dispatch(
                watch, exceptions.RevisionCompactedError(rs.compact_revision)
            )
            self._drop(watch)
            return

        if rs.canceled:
            # The server ended the watch on its own.
            reason = rs.cancel_reason
            if is_expired_token_error(reason) and self._renew_token_and_restart():
                return
            self._dispatch(watch, exceptions.WatchCanceledError(reason))
            self._drop(watch)
            return

        if rs.events:
            watch.next_revision = rs.events[-1].kv.mod_revision + 1
        else:
            # A progress notification: everything up to it was delivered.
            watch.next_revision = max(watch.next_revision, rs.header.revision + 1)
        new_events = [events.new_event(event) for event in rs.events]
        self._dispatch(watch, WatchResponse(rs.header, new_events))

    def _on_created(self, rs: etcdrpc.WatchResponse) -> None:
        if not self._sent:
            if not rs.canceled:
                self._send_cancel(rs.watch_id)
            return
        create = self._sent.popleft()
        watch = create.watch

        if rs.compact_revision != 0 or rs.canceled:
            err: Exception
            if rs.compact_revision != 0:
                err = exceptions.RevisionCompactedError(rs.compact_revision)
            else:
                # etcd refused the create (an invalid range, permission
                # denied, an expired auth token): the watch was not created.
                err = exceptions.WatchCanceledError(rs.cancel_reason)
                if not create.abandoned and is_expired_token_error(rs.cancel_reason):
                    # Restarting re-sends it, as an unanswered create.
                    self._sent.appendleft(create)
                    if self._renew_token_and_restart():
                        return
                    self._sent.popleft()
            self._send_next_create()
            if create.abandoned:
                return
            if create.future is not None:
                create.future.set(err=err)
            else:
                self._watches.pop(watch.id, None)
                self._dispatch(watch, err)
            return

        self._send_next_create()
        if create.abandoned:
            self._send_cancel(rs.watch_id)
            return

        self._token_renewed = False
        watch.server_id = rs.watch_id
        if watch.next_revision == 0:
            # A watch "from now" resumes at this revision itself, as the Go
            # client does: etcd 3.6 reads it after registering the watch, so a
            # write in between is counted in it yet still to come on the
            # stream. (Resuming one revision early can repeat an event from
            # just before the watch; two writes in that window can still be
            # missed.)
            watch.next_revision = rs.header.revision
        self._watches[watch.id] = watch
        self._by_server_id[rs.watch_id] = watch
        if create.future is not None:
            create.future.set(value=watch.id)

    def _on_end(self, generation: int, err: Optional[Exception]) -> None:
        if self._stream is None or generation != self._stream.generation:
            return
        self._stop_stream()
        self._stream_failed(err)

    # Stream handling.

    def _open_stream(self) -> None:
        # Opening now supersedes a pending reconnect (a restart() during the
        # backoff, say): its timer must not open a second stream later.
        self._reconnect_at = None
        self._generation += 1
        generation = self._generation
        requests: queue.Queue[Optional[etcdrpc.WatchRequest]] = queue.Queue()
        try:
            stub, credentials, metadata = self._stream_args()
            call = stub.Watch(
                _new_request_iter(requests),
                credentials=credentials,
                metadata=metadata,
            )
        except Exception as err:  # e.g. no endpoint available
            self._stream_failed(err)
            return
        self._stream = _Stream(generation, call, requests)
        reader = threading.Thread(
            target=self._read_stream,
            args=(generation, call),
            name=f"etcd3_watch_stream_{id(self):x}_{generation}",
            daemon=True,
        )
        reader.start()
        self._readers = [r for r in self._readers if r.is_alive()] + [reader]

        # Re-create the established watches where they stopped, then send the
        # callers' creates.
        for watch in self._watches.values():
            self._send_create(_Create(watch, None))
        self._send_waiting()

    def _read_stream(self, generation: int, call: Any) -> None:
        """Runs on the stream's own thread: only posts events."""
        try:
            for rs in call:
                self.post("response", generation, rs)
        except Exception as err:
            self.post("end", generation, err)
        else:
            self.post("end", generation, None)

    def _stream_args(self) -> StreamArgs:
        w = self._w
        if w._stream_factory is not None:
            return w._stream_factory()
        return w._watch_stub, w._credentials, w._metadata

    def _stop_stream(self) -> None:
        """Stop the current stream; its unanswered creates wait for the next."""
        stream, self._stream = self._stream, None
        if stream is None:
            return
        # etcd keeps a watch stream open after the client half-closes it, so
        # the call is cancelled too.
        stream.requests.put(None)
        cancel = getattr(stream.call, "cancel", None)
        if cancel is not None:
            cancel()
        unanswered = [c for c in self._sent if c.future is not None and not c.abandoned]
        self._waiting[0:0] = unanswered
        self._sent.clear()
        self._by_server_id.clear()
        for watch in self._watches.values():
            watch.server_id = None

    def _stream_failed(self, err: Optional[Exception]) -> None:
        if err is not None and self._w._on_stream_error is not None:
            try:
                self._w._on_stream_error(err)
            except Exception:
                _log.exception("etcd watch stream error handler failed")
        if not (self._watches or self._waiting):
            # Nothing to resume: the next create opens a stream.
            return
        if self._w.reconnect and self._is_transient(err):
            _log.warning(
                "etcd watch stream ended (%s), reconnecting in %.1fs",
                _describe(err),
                self._backoff,
            )
            self._reconnect_at = time.monotonic() + self._backoff
            self._backoff = min(self._backoff * 2, self._w.max_backoff)
            return
        self._fail_all(err or exceptions.WatchCanceledError("watch stream closed"))

    def _is_transient(self, err: Optional[Exception]) -> bool:
        if err is None:
            # The server closed the stream without an error.
            return True
        if not isinstance(err, grpc.RpcError):
            return False
        if is_expired_token_rpc_error(err):
            return self._renew_token()
        code = err.code() if callable(getattr(err, "code", None)) else None
        return code in _RETRYABLE_CODES

    def _renew_token(self) -> bool:
        renew = self._w._renew_token
        if renew is None:
            return False
        if self._token_renewed:
            # The token just obtained was refused too: give up this recovery
            # rather than loop. Reset, so a later one may try again.
            self._token_renewed = False
            return False
        try:
            renewed = renew()
        except Exception:
            _log.exception("Renewing the etcd auth token for a watch failed")
            return False
        self._token_renewed = renewed
        return renewed

    def _renew_token_and_restart(self) -> bool:
        """After etcd refused the stream's token: reopen with a new one."""
        if not self._renew_token():
            return False
        self._stop_stream()
        self._open_stream()
        return True

    def _send_waiting(self) -> None:
        waiting, self._waiting = self._waiting, []
        for create in waiting:
            self._send_create(create)

    def _send_create(self, create: _Create) -> None:
        assert self._stream is not None
        self._sent.append(create)
        if len(self._sent) == 1:
            self._stream.requests.put(create.watch.create_request())

    def _send_next_create(self) -> None:
        """Send the next create once the one before is answered.

        One create is in flight at a time, as in the Go client: a created
        response says nothing of which create it answers but its order, and
        though etcd answers in order, grpc-proxy may not.
        """
        if self._sent and self._stream is not None:
            self._stream.requests.put(self._sent[0].watch.create_request())

    def _send_cancel(self, server_id: int) -> None:
        if self._stream is not None:
            cancel = etcdrpc.WatchCancelRequest(watch_id=server_id)
            self._stream.requests.put(etcdrpc.WatchRequest(cancel_request=cancel))

    def _drop(self, watch: _Watch) -> None:
        """Forget a watch, cancelling it on the server."""
        self._watches.pop(watch.id, None)
        if watch.server_id is not None:
            self._by_server_id.pop(watch.server_id, None)
            self._send_cancel(watch.server_id)
            watch.server_id = None
        for create in self._sent:
            if create.watch is watch:
                create.abandoned = True

    def _dispatch(self, watch: _Watch, arg: WatchCallbackArg) -> None:
        self._dispatcher.dispatch(watch, arg)

    def _fail_all(self, err: Optional[Exception]) -> None:
        """End every watch and create with `err` (None: closed)."""
        self._stop_stream()
        self._reconnect_at = None
        for create in self._waiting:
            if create.future is not None:
                create.future.set(
                    err=err or exceptions.WatchCanceledError("watcher closed")
                )
        self._waiting = []
        watches, self._watches = list(self._watches.values()), {}
        for watch in watches:
            self._dispatch(watch, err)

    def _shut_down(self) -> None:
        self._fail_all(None)
        self._dispatcher.stop()
        # The stream calls are cancelled: their reader threads end shortly.
        for reader in self._readers:
            reader.join(_CLOSE_WAIT)


class WatchResponse:
    def __init__(
        self, header: etcdrpc.ResponseHeader, events: List[events.Event]
    ) -> None:
        self.header = header
        self.events = events


def _new_request_iter(
    _request_queue: "queue.Queue[Optional[etcdrpc.WatchRequest]]",
) -> Iterator[etcdrpc.WatchRequest]:
    while True:
        rq = _request_queue.get()
        if rq is None:
            return

        yield rq


def _describe(err: Optional[Exception]) -> str:
    if err is None:
        return "closed"
    if isinstance(err, grpc.RpcError) and callable(getattr(err, "code", None)):
        details = err.details() if callable(getattr(err, "details", None)) else ""
        return f"{err.code().name}: {details}"
    return repr(err)


def _safe_callback(callback: WatchCallback, response_or_err: WatchCallbackArg) -> None:
    try:
        callback(response_or_err)

    except Exception:
        _log.exception("Watch callback failed")
