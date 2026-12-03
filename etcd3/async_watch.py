"""Watches for the asyncio client.

The rules are those of the sync watcher (`watch._WatchState`); here they are
driven by asyncio tasks instead of threads: one task runs the state machine,
one reads each stream, one runs the callbacks.
"""

import asyncio
import inspect
import itertools
import logging
import time
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable, List, Optional, Set, Tuple

import grpc

from . import etcdrpc, exceptions
from .utils import BytesOrStr
from .watch import (
    _CLOSE_WAIT,
    Metadata,
    StreamFactory,
    WatchCallbackArg,
    _create_watch_request,
    _Watch,
    _WatchState,
)

_log = logging.getLogger(__name__)

#: A watch callback of the asyncio client: a plain function or a coroutine
#: function, run on the event loop, one at a time, in order.
AsyncWatchCallback = Callable[[WatchCallbackArg], Any]


class AsyncWatcher:
    """Runs all watches of an asyncio client over one gRPC stream.

    The asyncio counterpart of :class:`.Watcher`, with the same reconnect
    and resume behaviour. Callbacks run on the event loop, in order; a
    coroutine callback is awaited before the next one runs. They must not
    block the loop.

    It belongs to the event loop of its first :meth:`add_callback`;
    :meth:`cancel` alone may be called from any thread.
    """

    def __init__(
        self,
        watchstub: etcdrpc.WatchStub,
        timeout: Optional[float] = None,
        call_credentials: Optional[grpc.CallCredentials] = None,
        metadata: Metadata = None,
        stream_factory: Optional[StreamFactory] = None,
        renew_token: Optional[Callable[[], Awaitable[bool]]] = None,
        reconnect: bool = True,
        max_backoff: float = 5.0,
        on_stream_error: Optional[Callable[[Exception], None]] = None,
    ) -> None:
        """See :class:`.Watcher`; `renew_token` is a coroutine function."""
        self.timeout = timeout
        self._watch_stub = watchstub
        self._credentials = call_credentials
        self._metadata = metadata
        self._stream_factory = stream_factory
        self._renew_token = renew_token
        self.reconnect = reconnect
        self.max_backoff = max_backoff
        self._on_stream_error = on_stream_error

        self._loop: Optional[_AsyncWatchLoop] = None
        self._ids = itertools.count(1)
        # Ids of watches the caller cancelled that the loop has not yet
        # handled: the dispatcher drops their queued responses at once.
        self._cancelled_ids: Set[int] = set()

    async def add_callback(
        self,
        key: BytesOrStr,
        callback: AsyncWatchCallback,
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
        rq = _create_watch_request(
            key,
            range_end=range_end,
            start_revision=start_revision,
            progress_notify=progress_notify,
            filters=filters,
            prev_kv=prev_kv,
        )
        if self._loop is None:
            self._loop = _AsyncWatchLoop(self)
        loop = self._loop
        watch = _Watch(next(self._ids), rq.create_request, callback)
        answer = _AsyncAnswer()
        loop.post("add", watch, answer)
        try:
            await asyncio.wait_for(asyncio.shield(answer.future), self.timeout)
        except asyncio.TimeoutError:
            # etcd may still create it: the loop then cancels it.
            loop.post("abandon", watch)
            raise exceptions.WatchTimedOut() from None
        except asyncio.CancelledError:
            # The caller was cancelled: etcd may still create the watch,
            # which nobody could then cancel. The loop cancels it.
            loop.post("abandon", watch)
            raise
        if answer.err is not None:
            raise answer.err
        return watch.id

    def cancel(self, watch_id: int) -> None:
        # Callable from any thread, and from a garbage-collection finalizer
        # (see the client's watch_response): it only schedules the cancel on
        # the loop, taking no lock.
        self._cancelled_ids.add(watch_id)
        loop = self._loop
        if loop is not None:
            loop.post("cancel", watch_id)

    def restart(self) -> None:
        """Reopen the stream, re-creating every watch on the new one."""
        if self._loop is not None:
            self._loop.post("restart")

    async def is_idle(self) -> bool:
        """Whether no watch is registered on this watcher."""
        if self._loop is None:
            return True
        answer = _AsyncAnswer()
        self._loop.post("idle", answer)
        await answer.future
        return bool(answer.value)

    async def close(self) -> None:
        """End every watch, handing their callbacks None, and wait for the
        watcher's tasks to end.

        A later :meth:`add_callback` starts over with a new stream.
        """
        loop, self._loop = self._loop, None
        if loop is not None:
            await loop.close()


class _AsyncAnswer:
    """The answer to a command, set by the loop task."""

    def __init__(self) -> None:
        self.future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self.value: Any = None
        self.err: Optional[Exception] = None

    def set(self, value: Any = None, err: Optional[Exception] = None) -> None:
        self.value = value
        self.err = err
        if not self.future.done():
            self.future.set_result(None)


class _AsyncStream:
    """A watch stream fed from a queue, read by its own task."""

    def __init__(self, call: Any, requests: "asyncio.Queue[Optional[etcdrpc.WatchRequest]]") -> None:
        self.call = call
        self.requests = requests

    def send(self, request: etcdrpc.WatchRequest) -> None:
        self.requests.put_nowait(request)

    def close(self) -> None:
        # etcd keeps a watch stream open after the client half-closes it, so
        # the call is cancelled too.
        self.requests.put_nowait(None)
        self.call.cancel()


class _AsyncWatchLoop:
    """The tasks running a watcher's `_WatchState`, one event at a time."""

    def __init__(self, watcher: AsyncWatcher) -> None:
        self._w = watcher
        self._aio_loop = asyncio.get_running_loop()
        self._events: asyncio.Queue[Tuple[Any, ...]] = asyncio.Queue()
        self._callbacks: asyncio.Queue[Optional[Tuple[_Watch, WatchCallbackArg]]] = asyncio.Queue()
        # Stream readers and token renewals, awaited on shutdown.
        self._tasks: List[asyncio.Task[None]] = []
        self._state = _WatchState(self, watcher)
        self._task = self._aio_loop.create_task(self._run())
        self._dispatcher = self._aio_loop.create_task(self._run_callbacks())

    def post(self, kind: str, *args: Any) -> None:
        """Queue an event; callable from any thread, and from a GC finalizer.

        Every event goes through call_soon_threadsafe(), so events are
        handled in the order they were posted, whatever thread posted them,
        and none touches the queue from a finalizer that interrupted it.
        """
        try:
            self._aio_loop.call_soon_threadsafe(self._events.put_nowait, (kind, *args))
        except RuntimeError:
            # The event loop is closed: the watches ended with it.
            pass

    async def close(self) -> None:
        self.post("close")
        current = asyncio.current_task()
        # Not from a callback: the dispatcher would wait for itself.
        for task in (self._task, self._dispatcher):
            if task is not current:
                await task

    async def _run(self) -> None:
        state = self._state
        while True:
            timeout = None
            if state.reconnect_at is not None:
                timeout = max(0.0, state.reconnect_at - time.monotonic())
            try:
                kind, *args = await asyncio.wait_for(self._events.get(), timeout)
            except asyncio.TimeoutError:
                kind, args = "timer", []
            if kind == "close":
                await self._shut_down()
                return
            try:
                getattr(state, "on_" + kind)(*args)
            except Exception as err:
                # A bug here must not leave watches silently dead.
                _log.exception("etcd watch loop failed on %s", kind)
                state.fail_all(err)

    async def _run_callbacks(self) -> None:
        cancelled_ids = self._w._cancelled_ids
        while True:
            item = await self._callbacks.get()
            if item is None:
                return
            watch, arg = item
            if watch.cancelled or watch.id in cancelled_ids:
                # Queued before the caller cancelled the watch.
                continue
            try:
                result = watch.callback(arg)
                if inspect.isawaitable(result):
                    await result
            except (Exception, asyncio.CancelledError):
                # A coroutine callback may see a cancel of something it
                # awaits: it must not end the dispatcher for every watch.
                _log.exception("Watch callback failed")

    # The driver side (see watch._WatchDriver), called by the state.

    def open_stream(self, generation: int) -> _AsyncStream:
        requests: asyncio.Queue[Optional[etcdrpc.WatchRequest]] = asyncio.Queue()
        stub, credentials, metadata = self._stream_args()
        call = stub.Watch(_request_iter(requests), credentials=credentials, metadata=metadata)
        reader = self._aio_loop.create_task(self._read_stream(generation, call))
        self._tasks = [r for r in self._tasks if not r.done()] + [reader]
        return _AsyncStream(call, requests)

    def dispatch(self, watch: _Watch, arg: WatchCallbackArg) -> None:
        self._callbacks.put_nowait((watch, arg))

    def renew_token(self) -> None:
        self._tasks.append(self._aio_loop.create_task(self._renew()))

    def stream_error(self, err: Exception) -> None:
        if self._w._on_stream_error is not None:
            try:
                self._w._on_stream_error(err)
            except Exception:
                _log.exception("etcd watch stream error handler failed")

    async def _renew(self) -> None:
        renew = self._w._renew_token
        assert renew is not None
        try:
            renewed = bool(await renew())
        except Exception:
            _log.exception("Renewing the etcd auth token for a watch failed")
            renewed = False
        self.post("renewed", renewed)

    async def _read_stream(self, generation: int, call: Any) -> None:
        """The stream's own task: only posts events."""
        try:
            async for rs in call:
                self.post("response", generation, rs)
        except asyncio.CancelledError:
            # The stream was stopped (its call cancelled), or the watcher
            # closed: nothing to report.
            return
        except Exception as err:
            self.post("end", generation, err)
        else:
            self.post("end", generation, None)

    def _stream_args(self) -> Tuple[Any, Optional[grpc.CallCredentials], Metadata]:
        w = self._w
        if w._stream_factory is not None:
            return w._stream_factory()
        return w._watch_stub, w._credentials, w._metadata

    async def _shut_down(self) -> None:
        self._state.fail_all(None)
        self._callbacks.put_nowait(None)
        # The stream calls are cancelled: their readers end shortly.
        if self._tasks:
            _, pending = await asyncio.wait(self._tasks, timeout=_CLOSE_WAIT)
            for task in pending:
                task.cancel()


async def _request_iter(
    requests: "asyncio.Queue[Optional[etcdrpc.WatchRequest]]",
) -> AsyncIterator[etcdrpc.WatchRequest]:
    while True:
        rq = await requests.get()
        if rq is None:
            return
        yield rq
