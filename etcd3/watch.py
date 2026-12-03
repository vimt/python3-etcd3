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
    Protocol,
    Set,
    Tuple,
    TypedDict,
    Union,
)

import grpc

from . import etcdrpc, events, exceptions, utils
from ._common import is_expired_token_error, is_expired_token_rpc_error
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

_INITIAL_BACKOFF = 0.1


#: The stub, call credentials and metadata to open a watch stream with.
StreamArgs = Tuple[etcdrpc.WatchStub, Optional[grpc.CallCredentials], "Metadata"]
StreamFactory = Callable[[], StreamArgs]


class Watcher:
    """Runs all watches of a client over one gRPC stream.

    When the stream breaks on a transient error, it is reopened and every
    watch is re-created from the revision after the last one it delivered, so
    callbacks see neither gaps nor duplicates. The ids returned by
    :meth:`add_callback` stay valid across reconnects.

    All watch state is in a `_WatchState`, run by one event-loop thread
    (see `_WatchLoop`); the methods here only post commands to it and wait
    for the answer.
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

    def __init__(self, watch: _Watch, future: Optional["_Answer"]) -> None:
        self.watch = watch
        # The caller waiting for it; None when re-creating an existing watch
        # on a new stream.
        self.future = future
        # The caller gave up, or cancelled the watch: cancel it once created.
        self.abandoned = False


class _Stream:
    """The stream the state machine sends on, with its generation."""

    def __init__(self, generation: int, handle: "_StreamHandle") -> None:
        self.generation = generation
        self.handle = handle


class _StreamHandle(Protocol):
    """One open watch stream, as its driver opened it."""

    def send(self, request: etcdrpc.WatchRequest) -> None: ...

    def close(self) -> None: ...


class _WatchDriver(Protocol):
    """The IO side running a `_WatchState`: a thread, or an asyncio task.

    None of these block, and none calls back into the state: what they start
    (a stream's responses, a token renewal) comes back as later events.
    """

    def open_stream(self, generation: int) -> _StreamHandle:
        """Open a stream whose responses and end come back tagged with
        `generation`; raise if it cannot be opened."""
        ...

    def dispatch(self, watch: "_Watch", arg: WatchCallbackArg) -> None: ...

    def renew_token(self) -> None:
        """Get a new auth token; the outcome comes back as on_renewed()."""
        ...

    def stream_error(self, err: Exception) -> None: ...


class _WatchSettings(Protocol):
    """What the state machine reads from its watcher."""

    reconnect: bool
    max_backoff: float
    _cancelled_ids: Set[int]
    _renew_token: Optional[Callable[[], Any]]


class _Answer(Protocol):
    """Where a caller waits for a command's answer."""

    def set(self, value: Any = None, err: Optional[Exception] = None) -> None: ...


class _WatchState:
    """Every piece of watch state, and the rules changing it, without IO.

    Its driver (`_WatchLoop`, a thread) feeds it events one at a time: the
    callers' commands, each stream's responses and end (tagged with the
    stream's generation), the reconnect timer and the outcome of a token
    renewal; it acts through the driver (see `_WatchDriver`). Events from a
    stream that has since been replaced carry an old generation and are
    dropped.
    """

    def __init__(self, driver: _WatchDriver, settings: _WatchSettings) -> None:
        self._driver = driver
        self._settings = settings
        # Created watches by caller id, and by id on the current stream.
        self._watches: Dict[int, _Watch] = {}
        self._by_server_id: Dict[int, _Watch] = {}
        # Callers' creates waiting for a stream.
        self._waiting: List[_Create] = []
        # Creates sent on the current stream, in order: etcd answers them so.
        self._sent: Deque[_Create] = collections.deque()
        self._stream: Optional[_Stream] = None
        self._generation = 0
        #: When the driver is to call on_timer() (time.monotonic()), if set.
        self.reconnect_at: Optional[float] = None
        self._backoff = _INITIAL_BACKOFF
        # A new token was got and no create has succeeded with it yet.
        self._token_renewed = False
        # While a new token is being got: the error to end the watches with
        # if that fails. No stream is open meanwhile.
        self._renewing: Optional[Exception] = None

    # Commands from callers.

    def on_add(self, watch: _Watch, future: _Answer) -> None:
        self._waiting.append(_Create(watch, future))
        if self._stream is not None:
            self._send_waiting()
        elif self.reconnect_at is None and self._renewing is None:
            self._open_stream()

    def on_abandon(self, watch: _Watch) -> None:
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

    def on_cancel(self, watch_id: int) -> None:
        watch = self._watches.get(watch_id)
        if watch is not None:
            watch.cancelled = True
            self._drop(watch)
        # Marked on the watch now (in that order: no gap for the dispatcher).
        self._settings._cancelled_ids.discard(watch_id)

    def on_restart(self) -> None:
        self._stop_stream()
        if (self._watches or self._waiting) and self._renewing is None:
            self._open_stream()

    def on_idle(self, future: _Answer) -> None:
        busy = (
            self._watches
            or self._waiting
            or any(not create.abandoned for create in self._sent)
        )
        future.set(value=not busy)

    # Events from streams, the timer and the token renewal.

    def on_response(self, generation: int, rs: etcdrpc.WatchResponse) -> None:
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
            err = exceptions.WatchCanceledError(reason)
            if is_expired_token_error(reason) and self._start_renew(err):
                return
            self._dispatch(watch, err)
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
                    # Stopping the stream moves it back to the waiting creates.
                    self._sent.appendleft(create)
                    if self._start_renew(err):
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

    def on_end(self, generation: int, err: Optional[Exception]) -> None:
        if self._stream is None or generation != self._stream.generation:
            return
        self._stop_stream()
        self._stream_failed(err)

    def on_timer(self) -> None:
        self.reconnect_at = None
        if self._stream is None:
            self._open_stream()

    def on_renewed(self, renewed: bool) -> None:
        err, self._renewing = self._renewing, None
        if err is None:
            # The watches ended meanwhile.
            return
        if not renewed:
            self._fail_all(err)
            return
        self._token_renewed = True
        if self._watches or self._waiting:
            self._open_stream()

    def fail_all(self, err: Optional[Exception]) -> None:
        """End every watch and create with `err` (None: closed)."""
        self._fail_all(err)

    # Stream handling.

    def _open_stream(self) -> None:
        # Opening now supersedes a pending reconnect (a restart() during the
        # backoff, say): its timer must not open a second stream later.
        self.reconnect_at = None
        self._generation += 1
        try:
            handle = self._driver.open_stream(self._generation)
        except Exception as err:  # e.g. no endpoint available
            self._stream_failed(err)
            return
        self._stream = _Stream(self._generation, handle)

        # Re-create the established watches where they stopped, then send the
        # callers' creates.
        for watch in self._watches.values():
            self._send_create(_Create(watch, None))
        self._send_waiting()

    def _stop_stream(self) -> None:
        """Stop the current stream; its unanswered creates wait for the next."""
        stream, self._stream = self._stream, None
        if stream is None:
            return
        stream.handle.close()
        unanswered = [c for c in self._sent if c.future is not None and not c.abandoned]
        self._waiting[0:0] = unanswered
        self._sent.clear()
        self._by_server_id.clear()
        for watch in self._watches.values():
            watch.server_id = None

    def _stream_failed(self, err: Optional[Exception]) -> None:
        if err is not None:
            self._driver.stream_error(err)
        if not (self._watches or self._waiting):
            # Nothing to resume: the next create opens a stream.
            return
        reconnect = self._settings.reconnect
        if (
            reconnect
            and err is not None
            and is_expired_token_rpc_error(err)
            and self._start_renew(err)
        ):
            return
        if reconnect and self._is_transient(err):
            _log.warning(
                "etcd watch stream ended (%s), reconnecting in %.1fs",
                _describe(err),
                self._backoff,
            )
            self.reconnect_at = time.monotonic() + self._backoff
            self._backoff = min(self._backoff * 2, self._settings.max_backoff)
            return
        self._fail_all(err or exceptions.WatchCanceledError("watch stream closed"))

    def _is_transient(self, err: Optional[Exception]) -> bool:
        if err is None:
            # The server closed the stream without an error.
            return True
        if not isinstance(err, grpc.RpcError):
            return False
        code = err.code() if callable(getattr(err, "code", None)) else None
        return code in _RETRYABLE_CODES

    def _start_renew(self, err: Exception) -> bool:
        """After etcd refused the stream's token: stop the stream and get a
        new token, then reopen (see on_renewed). If that fails, every watch
        ends with `err`: none can be re-created without a token.

        False when no new token is to be had: no credentials, or the one just
        got was refused too (then give up this recovery rather than loop, and
        reset, so a later one may try again).
        """
        if self._settings._renew_token is None:
            return False
        if self._token_renewed:
            self._token_renewed = False
            return False
        self._stop_stream()
        self.reconnect_at = None
        self._renewing = err
        self._driver.renew_token()
        return True

    def _send_waiting(self) -> None:
        waiting, self._waiting = self._waiting, []
        for create in waiting:
            self._send_create(create)

    def _send_create(self, create: _Create) -> None:
        assert self._stream is not None
        self._sent.append(create)
        if len(self._sent) == 1:
            self._stream.handle.send(create.watch.create_request())

    def _send_next_create(self) -> None:
        """Send the next create once the one before is answered.

        One create is in flight at a time, as in the Go client: a created
        response says nothing of which create it answers but its order, and
        though etcd answers in order, grpc-proxy may not.
        """
        if self._sent and self._stream is not None:
            self._stream.handle.send(self._sent[0].watch.create_request())

    def _send_cancel(self, server_id: int) -> None:
        if self._stream is not None:
            cancel = etcdrpc.WatchCancelRequest(watch_id=server_id)
            self._stream.handle.send(etcdrpc.WatchRequest(cancel_request=cancel))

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
        self._driver.dispatch(watch, arg)

    def _fail_all(self, err: Optional[Exception]) -> None:
        self._stop_stream()
        self.reconnect_at = None
        self._renewing = None
        for create in self._waiting:
            if create.future is not None:
                create.future.set(
                    err=err or exceptions.WatchCanceledError("watcher closed")
                )
        self._waiting = []
        watches, self._watches = list(self._watches.values()), {}
        for watch in watches:
            self._dispatch(watch, err)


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


class _ThreadStream:
    """A watch stream fed from a queue, read by its own thread."""

    def __init__(
        self, call: Any, requests: "queue.Queue[Optional[etcdrpc.WatchRequest]]"
    ) -> None:
        self.call = call
        self.requests = requests

    def send(self, request: etcdrpc.WatchRequest) -> None:
        self.requests.put(request)

    def close(self) -> None:
        # etcd keeps a watch stream open after the client half-closes it, so
        # the call is cancelled too.
        self.requests.put(None)
        cancel = getattr(self.call, "cancel", None)
        if cancel is not None:
            cancel()


class _WatchLoop(threading.Thread):
    """The thread running a watcher's `_WatchState`, one event at a time.

    Events come from `self._events`: the callers' commands, each stream's
    responses and end (posted by that stream's reader thread), and the
    outcome of a token renewal; the reconnect timer is the queue's get
    timeout. Only this thread touches the state, so it needs no lock.
    """

    def __init__(self, watcher: Watcher) -> None:
        super().__init__(name=f"etcd3_watch_{id(self):x}", daemon=True)
        self._w = watcher
        # A SimpleQueue: Watcher.cancel() posts from GC finalizers too.
        self._events: queue.SimpleQueue[Tuple[Any, ...]] = queue.SimpleQueue()
        self._dispatcher = _Dispatcher(
            f"etcd3_watch_callbacks_{id(self):x}", watcher._cancelled_ids
        )
        # Reader threads of the streams, joined on shutdown.
        self._readers: List[threading.Thread] = []
        self._state = _WatchState(self, watcher)

    def post(self, kind: str, *args: Any) -> None:
        self._events.put((kind, *args))

    def run(self) -> None:
        state = self._state
        while True:
            timeout = None
            if state.reconnect_at is not None:
                timeout = max(0.0, state.reconnect_at - time.monotonic())
            try:
                kind, *args = self._events.get(timeout=timeout)
            except queue.Empty:
                kind, args = "timer", []
            if kind == "close":
                self._shut_down()
                return
            try:
                getattr(state, "on_" + kind)(*args)
            except Exception as err:
                # A bug here must not leave watches silently dead.
                _log.exception("etcd watch loop failed on %s", kind)
                state.fail_all(err)

    # The driver side (see _WatchDriver), called by the state.

    def open_stream(self, generation: int) -> _ThreadStream:
        requests: queue.Queue[Optional[etcdrpc.WatchRequest]] = queue.Queue()
        stub, credentials, metadata = self._stream_args()
        call = stub.Watch(
            _new_request_iter(requests),
            credentials=credentials,
            metadata=metadata,
        )
        reader = threading.Thread(
            target=self._read_stream,
            args=(generation, call),
            name=f"etcd3_watch_stream_{id(self):x}_{generation}",
            daemon=True,
        )
        reader.start()
        self._readers = [r for r in self._readers if r.is_alive()] + [reader]
        return _ThreadStream(call, requests)

    def dispatch(self, watch: _Watch, arg: WatchCallbackArg) -> None:
        self._dispatcher.dispatch(watch, arg)

    def renew_token(self) -> None:
        renew = self._w._renew_token
        assert renew is not None
        try:
            renewed = bool(renew())
        except Exception:
            _log.exception("Renewing the etcd auth token for a watch failed")
            renewed = False
        self.post("renewed", renewed)

    def stream_error(self, err: Exception) -> None:
        if self._w._on_stream_error is not None:
            try:
                self._w._on_stream_error(err)
            except Exception:
                _log.exception("etcd watch stream error handler failed")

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

    def _shut_down(self) -> None:
        self._state.fail_all(None)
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
