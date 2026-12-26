"""Core message consumer implementing the smart-consumer architecture."""

from __future__ import annotations

import asyncio
import inspect
import multiprocessing
import os
import signal
import sys
import threading
import time
import uuid
from concurrent.futures import Future, ProcessPoolExecutor
from functools import partial
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Final,
)

from planq.backoff import full_jitter
from planq.context import (
    PlanqContext,
    _planq_context,
    get_planq_context,
    request_shutdown,
    reset_shutdown,
)
from planq.enums import ExecutionMode, Header, JsonRpcError, LogEvent
from planq.exceptions import (
    FeatureNotSupportedError,
    HandlerTimeout,
    InvalidParamsError,
    MaxRetriesExceeded,
    MethodNotFound,
    ProcessShutdown,
    RejectMessage,
    RetryMessage,
    Shutdown,
)
from planq.log import get_planq_logger
from planq.middleware import (
    DeadlineMiddleware,
    Middleware,
)
from planq.models import (
    ConsumerSettings,
    JsonRpcErrorDetail,
    JsonRpcResponse,
    TaskResult,
    TaskRoute,
)
from planq.params import ParamsConverter
from planq.tracing import parse_traceparent_and_generate_span

if TYPE_CHECKING:
    from collections.abc import Awaitable

    from planq.app import Planq
    from planq.message import BrokerMessage
    from planq.types import RetryCondition, Seconds

    type CallNext = Callable[[BrokerMessage], Awaitable[JsonRpcResponse | None]]

logger = get_planq_logger(__name__)

#: Fallback max retries when neither route nor consumer settings specify one.
DEFAULT_MAX_RETRIES: Final[int] = 3


def _sigalrm_handler(signum: int, frame: object) -> None:
    raise HandlerTimeout()


def _sigterm_handler(signum: int, frame: object) -> None:
    raise ProcessShutdown()


def should_retry(
    exc: BaseException,
    retry_on: (
        RetryCondition | list[RetryCondition] | tuple[RetryCondition, ...]
    ),
) -> bool:
    """Check if exception matches any retry condition.

    Args:
        exc: The exception that was raised.
        retry_on: Single condition or list of conditions to check.

    Returns:
        True if exception matches any condition, False otherwise.
    """
    if isinstance(retry_on, (list, tuple)):
        conditions = retry_on
    else:
        conditions = (retry_on,)

    for condition in conditions:
        # BaseException (not Exception) so cancellation types such as
        # HandlerTimeout remain valid retry_on conditions.
        if isinstance(condition, type) and issubclass(condition, BaseException):
            if isinstance(exc, condition):
                return True

        elif callable(condition):
            try:
                if condition(exc):
                    return True
            except Exception as predicate_exc:
                logger.error(
                    "Error evaluating retry predicate: %s",
                    predicate_exc,
                    exc_info=predicate_exc,
                    extra={"event": LogEvent.RETRY_PREDICATE_ERROR},
                )
                return False

    return False


def _worker_main(
    task_id: str,
    monitoring_queue: Any,
    fn: Callable[..., Any],
    /,
    *args: Any,
    **kwargs: Any,
) -> Any:
    signal.signal(signal.SIGALRM, _sigalrm_handler)
    signal.signal(signal.SIGTERM, _sigterm_handler)
    monitoring_queue.put((task_id, os.getpid()))
    try:
        return fn(*args, **kwargs)
    finally:
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)


class _ProcessPool:
    """Wraps ProcessPoolExecutor with PID tracking and signal-based kill.

    Uses a single Manager().Queue() shared across all workers to collect
    (task_id, pid) handshakes. A background thread maintains the
    active_pids map and handles the KOS (Kill-On-Sight) race condition:
    if kill_task() is called before the PID is registered, the task_id
    is added to kos; when the PID arrives, the monitor kills it immediately.

    Attributes:
        _executor: Underlying ProcessPoolExecutor.
        _active_pids: Mapping of live task_id → worker PID.
        _kos: Set of task_ids to be killed immediately on PID registration.
    """

    def __init__(self, max_workers: int) -> None:
        """Initialize the pool with a monitoring queue and background thread.

        Args:
            max_workers: Maximum concurrent worker processes.
        """
        self._manager = multiprocessing.Manager()
        self._monitoring_queue = self._manager.Queue()
        self._executor = ProcessPoolExecutor(max_workers=max_workers)
        self._active_pids: dict[str, int] = {}
        self._kos: set[str] = set()
        self._lock = threading.Lock()
        self._monitor = threading.Thread(target=self._monitor_pids, daemon=True)
        self._monitor.start()

    def _monitor_pids(self) -> None:
        while True:
            try:
                task_id, pid = self._monitoring_queue.get()
                if task_id is None:  # poison pill → shutdown
                    break
                with self._lock:
                    if task_id in self._kos:
                        self._kos.discard(task_id)
                        try:
                            os.kill(pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    else:
                        self._active_pids[task_id] = pid
            except Exception as exc:
                logger.error(
                    "Process pool monitor error",
                    exc_info=exc,
                    extra={"event": LogEvent.PROCESS_MONITOR_ERROR},
                )

    def submit(
        self,
        fn: Callable[..., Any],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> tuple[Future[Any], str]:
        """Submit a callable for execution and return a (future, task_id) pair.

        Args:
            fn: Callable to execute in the worker process.
            *args: Positional arguments forwarded to fn.
            **kwargs: Keyword arguments forwarded to fn.

        Returns:
            A tuple of (Future, task_id) where task_id can be passed to
            kill_task().
        """
        task_id = uuid.uuid4().hex
        wrapped = partial(
            _worker_main,
            task_id,
            self._monitoring_queue,
            fn,
            *args,
            **kwargs,
        )
        future: Future[Any] = self._executor.submit(wrapped)
        future.add_done_callback(lambda _: self._cleanup(task_id))
        return future, task_id

    def _cleanup(self, task_id: str) -> None:
        with self._lock:
            self._active_pids.pop(task_id, None)

    def kill_task(self, task_id: str, sig: int = signal.SIGALRM) -> None:
        """Send signal to worker running task_id, or add to KOS if not started.

        Args:
            task_id: ID returned by submit().
            sig: Signal to send. SIGALRM for soft kill, SIGKILL for hard kill.
        """
        with self._lock:
            pid = self._active_pids.get(task_id)
            if pid is None:
                self._kos.add(task_id)
                return
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            pass

    def shutdown(self, *, wait: bool = True) -> None:
        """Shut down the pool, monitor thread, and manager.

        Args:
            wait: If True, block until all workers finish.
        """
        self._monitoring_queue.put((None, None))  # poison pill
        self._executor.shutdown(wait=wait)
        self._manager.shutdown()


class PlanqConsumer:
    """Transport-agnostic async task queue consumer.

    Processes messages through an onion-style middleware pipeline
    followed by routing and execution. Built-in middlewares handle
    deadline checks; retry and transport operations are consolidated
    in ``_process_message``.

    Register handlers via :meth:`Planq.task`, then pass the
    :class:`Planq` app to this consumer and call :meth:`run` to
    start consuming. Handles SIGINT/SIGTERM for graceful shutdown.

    Attributes:
        app: The Planq application instance.
        broker: The broker instance used to publish and consume messages.
        routes: Mapping of method name to :class:`~planq.models.TaskRoute`.
    """

    def __init__(
        self,
        app: Planq,
        process_workers: int | None = None,
        settings: ConsumerSettings | None = None,
        middlewares: list[Middleware] | None = None,
        *,
        install_signal_handlers: bool = True,
    ) -> None:
        """Initialize the consumer with a Planq application.

        Args:
            app: The Planq application containing broker and routes.
            process_workers: Number of worker processes for
                ``ExecutionMode.PROCESS`` tasks. ``None`` disables
                process-pool execution.
            settings: Runtime tuning parameters. Defaults to
                :class:`~planq.models.ConsumerSettings` with default
                values if not provided.
            middlewares: Ordered list of
                :class:`~planq.middleware.Middleware` instances.
                Defaults to ``[DeadlineMiddleware()]`` when ``None``.
                Pass an empty list to disable all middleware.
            install_signal_handlers: When True (default), ``run()``
                installs SIGINT and SIGTERM handlers that trigger a
                graceful shutdown. Set to False when embedding the
                consumer in a host application that already owns
                these signals (e.g., uvicorn ASGI lifespan). In that
                case, call :meth:`stop` from the host's shutdown
                hook to drain the consumer.
        """
        self.app = app
        self.broker = app.broker
        self.routes = app.routes

        self._pool: _ProcessPool | None = (
            _ProcessPool(max_workers=process_workers)
            if process_workers
            else None
        )
        self._settings = (
            settings if settings is not None else ConsumerSettings()
        )
        self._middlewares: list[Middleware] = (
            middlewares if middlewares is not None else [DeadlineMiddleware()]
        )
        self._params_converter = ParamsConverter()
        self._build_pipeline()
        self._reject_callbacks = []
        self._heartbeat_callbacks: list[Callable[[], Any]] = []
        self._install_signal_handlers = install_signal_handlers
        self._shutdown_event: asyncio.Event = asyncio.Event()

    async def stop(self) -> None:
        """Signal a graceful shutdown of the consumer loop.

        Safe to call from another coroutine (e.g., an ASGI
        ``lifespan.shutdown`` handler). Sets the internal
        shutdown event; each per-queue consumer races its next
        ``broker.consume()`` poll against this event and returns
        as soon as shutdown fires, even on an idle broker whose
        poll would otherwise block indefinitely (XREADGROUP, SQS
        long-poll, ``asyncio.Queue.get()``). In-flight messages
        are drained by the ``asyncio.TaskGroup`` in :meth:`run`
        before it returns.

        Idempotent: safe to call before :meth:`run` starts (in
        which case ``run()`` exits on the first fetch), after
        :meth:`run` completes, or multiple times.
        """
        self._initiate_shutdown()

    def _initiate_shutdown(self) -> None:
        """Begin graceful shutdown of this consumer.

        Broadcasts a cooperative :class:`Shutdown` to in-flight
        ASYNC/THREAD handlers (so a handler polling
        :meth:`PlanqContext.check_cancellation` can persist progress
        and unwind) and stops the per-queue poll loops. Used as both
        the SIGINT/SIGTERM handler and the body of :meth:`stop`.
        """
        request_shutdown(Shutdown())
        self._shutdown_event.set()

    def on_reject(
        self,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a callback invoked when a message is rejected.

        The decorated function receives the :class:`BrokerMessage` and
        the :class:`RejectMessage` exception that caused rejection.

        Returns:
            A decorator that registers the callback and returns it
            unchanged.
        """

        def decorator(
            func: Callable[..., Any],
        ) -> Callable[..., Any]:
            self._reject_callbacks.append(func)
            return func

        return decorator

    async def _execute_reject_callbacks(
        self,
        msg: BrokerMessage,
        exc: Exception,
    ) -> None:
        if not self._reject_callbacks:
            return

        results = await asyncio.gather(
            *(callback(msg, exc) for callback in self._reject_callbacks),
            return_exceptions=True,
        )

        for callback, result in zip(self._reject_callbacks, results):
            if isinstance(result, Exception):
                log_ctx = {
                    "event": LogEvent.REJECT_CALLBACK_ERROR,
                    "callback": callback.__qualname__,
                }
                logger.error(
                    "Reject callback %(callback)r failed",
                    log_ctx,
                    exc_info=result,
                    extra=log_ctx,
                )

    def on_heartbeat(
        self,
    ) -> Callable[[Callable[[], Any]], Callable[[], Any]]:
        """Register a callback invoked on each heartbeat tick.

        The decorated function takes no arguments and may be sync or
        async. Use it to emit a liveness signal that is not file-based
        (e.g. systemd ``sd_notify``, a metrics push, or a "last seen"
        database row). For a plain file-mtime heartbeat, set
        :attr:`ConsumerSettings.heartbeat_file` instead -- no callback
        needed.

        The heartbeat loop runs while :meth:`run` is active whenever a
        ``heartbeat_file`` is configured or at least one callback is
        registered, ticking every
        :attr:`ConsumerSettings.heartbeat_interval` seconds.

        Returns:
            A decorator that registers the callback and returns it
            unchanged.
        """

        def decorator(
            func: Callable[[], Any],
        ) -> Callable[[], Any]:
            self._heartbeat_callbacks.append(func)
            return func

        return decorator

    def _heartbeat_enabled(self) -> bool:
        """Heartbeat runs when a file sink or a callback is configured."""
        return bool(self._settings.heartbeat_file) or bool(
            self._heartbeat_callbacks
        )

    @staticmethod
    def _write_heartbeat(path: str) -> None:
        """Create the heartbeat file (and parents) and bump its mtime."""
        file_path = Path(path)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.touch()

    async def _heartbeat_tick(self) -> None:
        """Emit one heartbeat: touch the file (if set) and run callbacks.

        Each callback is isolated -- an exception in one is logged and
        does not prevent the others or future ticks. Callbacks may be
        sync or async.
        """
        if self._settings.heartbeat_file:
            self._write_heartbeat(self._settings.heartbeat_file)

        for callback in self._heartbeat_callbacks:
            try:
                result = callback()
                if inspect.isawaitable(result):
                    await result
            except Exception:
                log_ctx = {
                    "event": LogEvent.HEARTBEAT_CALLBACK_ERROR,
                    "callback": callback.__qualname__,
                }
                logger.error(
                    "Heartbeat callback %(callback)r failed",
                    log_ctx,
                    exc_info=True,
                    extra=log_ctx,
                )

    async def _heartbeat_loop(self) -> None:
        """Emit heartbeats until shutdown.

        Ticks immediately, then every ``heartbeat_interval`` seconds.
        Races the interval against the shutdown event so :meth:`stop`
        returns promptly instead of waiting out the interval.
        """
        interval = self._settings.heartbeat_interval
        await self._heartbeat_tick()
        while not self._shutdown_event.is_set():
            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(), timeout=interval
                )
            except TimeoutError:
                await self._heartbeat_tick()
            else:
                break

    def _calculate_backoff(self, delivery_count: int) -> Seconds:
        # Full Jitter Backoff Strategy
        s = self._settings
        return full_jitter(
            delivery_count, s.retry_base_delay, s.retry_max_delay
        )

    def _get_max_retries(self, route: TaskRoute) -> int:
        """Determine max retries using priority: route → settings → default.

        Args:
            route: The route being executed.

        Returns:
            The effective max retries value to use.
        """
        if route.max_retries is not None:
            return route.max_retries
        if self._settings.max_retries is not None:
            return self._settings.max_retries
        return DEFAULT_MAX_RETRIES

    def _get_retry_on(
        self, route: TaskRoute
    ) -> (
        RetryCondition
        | list[RetryCondition]
        | tuple[RetryCondition, ...]
        | None
    ):
        """Resolve retry conditions using priority: route → settings.

        A route's own ``retry_on`` wins, including an empty list/tuple
        which means "never retry" and opts out of the consumer default.
        ``None`` defers to the consumer-level default (which may also be
        ``None``, meaning no retries).

        Args:
            route: The route being executed.

        Returns:
            The effective retry conditions, or ``None`` for no retries.
        """
        if route.retry_on is not None:
            return route.retry_on
        return self._settings.retry_on

    def _run_before_execute_hooks(self, ctx: PlanqContext) -> None:
        for mw in self._middlewares:
            mw.before_execute(ctx)

    def _run_after_execute_hooks(self, ctx: PlanqContext) -> None:
        for mw in reversed(self._middlewares):
            try:
                mw.after_execute(ctx)
            except Exception:
                logger.exception(
                    "after_execute failed for %s",
                    type(mw).__qualname__,
                )

    async def _execute_async(
        self,
        handler: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        time_limit: float | None,
    ) -> Any:
        ctx = get_planq_context()
        try:
            self._run_before_execute_hooks(ctx)
            if time_limit is None:
                return await handler(*args, **kwargs)
            try:
                async with asyncio.timeout(time_limit):
                    return await handler(*args, **kwargs)
            except TimeoutError as e:
                raise HandlerTimeout(time_limit) from e
        finally:
            self._run_after_execute_hooks(ctx)

    async def _execute_thread(
        self,
        handler: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        time_limit: float | None,
    ) -> Any:
        ctx = get_planq_context()

        def _run_with_hooks() -> Any:
            try:
                self._run_before_execute_hooks(ctx)
                return handler(*args, **kwargs)
            finally:
                self._run_after_execute_hooks(ctx)

        if time_limit is None:
            return await asyncio.to_thread(_run_with_hooks)

        try:
            async with asyncio.timeout(time_limit):
                return await asyncio.to_thread(_run_with_hooks)
        except TimeoutError as e:
            timeout = HandlerTimeout(time_limit)
            ctx.cancel(timeout)
            raise timeout from e

    async def _execute_process(
        self,
        handler: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        time_limit: float | None,
        grace_period: float | None,
    ) -> Any:
        if self._pool is None:
            raise RuntimeError(
                f"ProcessPoolExecutor not configured; "
                f"set process_workers in {type(self).__name__}"
            )

        if sys.platform == "win32" and time_limit is not None:
            raise FeatureNotSupportedError("process_time_limit", "Windows")

        cf_future, task_id = self._pool.submit(handler, *args, **kwargs)
        future = asyncio.wrap_future(cf_future)

        if time_limit is None:
            return await future

        grace = (
            grace_period
            if grace_period is not None
            else self._settings.process_timeout_grace_period
        )
        try:
            async with asyncio.timeout(time_limit):
                return await future
        except TimeoutError as e:
            self._pool.kill_task(task_id, signal.SIGALRM)
            await asyncio.sleep(grace)
            self._pool.kill_task(task_id, signal.SIGKILL)
            raise HandlerTimeout(time_limit) from e

    async def _execute(
        self,
        route: TaskRoute,
        params: Any,
        method: str,
    ) -> Any:
        args, kwargs = self._params_converter.convert(
            signature=route.param_meta,
            params=params,
            method=method,
            dataclass_parser=self._settings.dataclass_parser,
        )

        start_perf = time.perf_counter()
        start_process = time.process_time()

        try:
            match route.mode:
                case ExecutionMode.ASYNC:
                    return await self._execute_async(
                        handler=route.handler,
                        args=args,
                        kwargs=kwargs,
                        time_limit=route.time_limit,
                    )
                case ExecutionMode.THREAD:
                    return await self._execute_thread(
                        handler=route.handler,
                        args=args,
                        kwargs=kwargs,
                        time_limit=route.time_limit,
                    )
                case ExecutionMode.PROCESS:
                    return await self._execute_process(
                        handler=route.handler,
                        args=args,
                        kwargs=kwargs,
                        time_limit=route.time_limit,
                        grace_period=route.grace_period,
                    )
                case _:  # pragma: no cover
                    # Unreachable: all ExecutionMode values handled above
                    raise AssertionError(
                        f"Unknown execution mode: {route.mode}"
                    )
        finally:
            ctx = get_planq_context()
            ctx.rpc_duration = round(time.perf_counter() - start_perf, 4)
            ctx.rpc_cpu = round(time.process_time() - start_process, 4)

    def _build_pipeline(self) -> None:
        """Build the middleware chain ending at _router_endpoint."""
        pipeline: CallNext = self._router_endpoint
        for mw in reversed(self._middlewares):
            pipeline = self._wrap_middleware(mw, pipeline)
        self._pipeline = pipeline

    @staticmethod
    def _wrap_middleware(mw: Middleware, call_next: CallNext) -> CallNext:
        async def wrapped(msg: BrokerMessage) -> JsonRpcResponse | None:
            return await mw(msg, call_next)

        return wrapped

    async def _router_endpoint(
        self,
        msg: BrokerMessage,
    ) -> JsonRpcResponse | None:
        """Terminal pipeline stage: routing, execution, and retry logic.

        Args:
            msg: The incoming broker message.

        Returns:
            ``JsonRpcResponse`` for requests with reply_to,
            ``None`` otherwise.

        Raises:
            RetryMessage: When the message should be requeued.
            RejectMessage: When the message should be permanently discarded.
        """
        method = msg.body.method

        # 1. Route
        if (route := self.routes.get(method)) is None:
            raise MethodNotFound(method)

        # 2. Execute handler
        ctx = get_planq_context()
        ctx.route = route
        ctx.max_attempts = max_attempts = self._get_max_retries(route) + 1

        handler_exc: Exception | HandlerTimeout | None = None
        result: Any = None
        try:
            result = await self._execute(route, msg.body.params, method)
        except RetryMessage:
            raise  # propagate RetryMessage without modification
        except Shutdown:
            # Worker is shutting down mid-handler: never treat as a
            # handler fault. Propagate so the transport requeues the
            # message regardless of retry_on (handled in
            # _process_message).
            raise
        except InvalidParamsError as exc:
            if msg.correlation_id is not None and msg.reply_to:
                return JsonRpcResponse(
                    id=msg.correlation_id,
                    error=JsonRpcErrorDetail(
                        code=JsonRpcError.INVALID_PARAMS,
                        message=str(exc),
                        data=exc.errors,
                    ),
                )
            raise  # falls to RejectMessage handling
        except HandlerTimeout as exc:
            # HandlerTimeout is a BaseException (cancellation), so the
            # generic `except Exception` below no longer catches it.
            # Treat a deadline like a handler error: it flows through the
            # retry_on / reject decision in step 3.
            handler_exc = exc
        except Exception as exc:
            handler_exc = exc

        # 3. Handle errors
        if handler_exc is not None:
            retry_on = self._get_retry_on(route)
            if retry_on is None or should_retry(handler_exc, retry_on) is False:
                rejection = RejectMessage(
                    "Message processing failed with a non-retryable "
                    f"error for method '{method}'."
                )
                disabled = retry_on is None or (
                    isinstance(retry_on, (list, tuple)) and not retry_on
                )
                rejection._retry_reason = (
                    "retry_disabled" if disabled else "retry_on_mismatch"
                )
                raise rejection from handler_exc

            if msg.delivery_count < max_attempts:
                log_ctx = {
                    "event": LogEvent.HANDLER_RETRYING,
                    "error_type": type(handler_exc).__name__,
                    "error_msg": str(handler_exc),
                }
                logger.warning(
                    "Message processing failed for method %(method)r."
                    " Retrying. Reason: %(error_type)s(%(error_msg)r)",
                    log_ctx,
                    extra=log_ctx,
                )
                raise RetryMessage

            if msg.correlation_id is None or not msg.reply_to:
                rejection = MaxRetriesExceeded(max_attempts, method)
                rejection._retry_reason = "max_retries_exceeded"
                raise rejection from handler_exc

            return JsonRpcResponse(
                id=msg.correlation_id,
                error=JsonRpcErrorDetail(
                    code=JsonRpcError.INTERNAL_ERROR,
                    message=str(handler_exc),
                ),
            )

        # 4. Unwrap TaskResult
        handler_headers: dict[str, str] | None = None
        if isinstance(result, TaskResult):
            handler_headers = result.headers
            result = result.result

        # 5. Build response for requests
        if msg.correlation_id is not None:
            if not msg.reply_to:
                return None

            response = JsonRpcResponse(
                id=msg.correlation_id,
                result=result,
            )
            if handler_headers:
                response.headers.update(handler_headers)

            return response

        return None

    @staticmethod
    def _log_rejection(
        msg: BrokerMessage, exc: RejectMessage, max_attempts: int | None
    ) -> None:
        """Report the handler failure while preserving the rejection signal."""
        error: BaseException = exc
        reason = exc._retry_reason
        if reason is not None and exc.__cause__ is not None:
            error = exc.__cause__

        if isinstance(error, MethodNotFound):
            reason = "method_not_found"
        elif isinstance(error, InvalidParamsError):
            reason = "invalid_params"
        elif isinstance(error, RejectMessage):
            reason = "explicit"

        # Middleware can reject a message before route selection.
        attempt = str(msg.delivery_count)
        if max_attempts is not None:
            attempt += f"/{max_attempts}"
        detail = str(error) if isinstance(error, RejectMessage) else str(exc)
        logger.error(
            "Rejecting message %s for method %r (attempt %s, %s). %s",
            msg.message_id,
            msg.body.method,
            attempt,
            reason,
            detail,
            extra={
                "event": LogEvent.MESSAGE_REJECTING,
                "reason": detail,
                "rejection_reason": reason,
                "error_type": type(error).__name__,
            },
            exc_info=error,
        )

    async def _process_message(self, msg: BrokerMessage) -> None:
        """Run the middleware pipeline and handle transport operations.

        This method is purely transport logic: it runs the pipeline,
        publishes responses, and translates control-flow exceptions
        into broker ack/nack/reject calls.

        Args:
            msg: The incoming broker message.
        """
        ctx = get_planq_context()
        ctx.msg = msg
        ctx.trace = parse_traceparent_and_generate_span(
            msg.headers.get(Header.TRACEPARENT)
        )
        ctx.broker_latency = round(msg.received_at - msg.enqueued_at, 3)
        ctx.internal_latency = round(time.time() - msg.received_at, 3)

        try:
            start_perf = time.perf_counter()
            start_process = time.process_time()

            response = await self._pipeline(msg)

            ctx.pipeline_duration = round(time.perf_counter() - start_perf, 4)
            ctx.pipeline_cpu = round(time.process_time() - start_process, 4)

        except RetryMessage as exc:
            if (backoff := exc.delay) is None:
                backoff = self._calculate_backoff(msg.delivery_count)
            log_ctx = {
                "event": LogEvent.MESSAGE_REQUEUEING,
                "delay_seconds": backoff,
            }
            logger.info(
                "Message ID: %(message_id)s. Requeueing for retry."
                " Method: %(method)r,"
                " Attempt: %(current_attempt)d/%(max_attempts)d,"
                " Delay: %(delay_seconds).1fs.",
                log_ctx,
                extra=log_ctx,
            )
            await msg.nack(backoff)

        except Shutdown as exc:
            # Worker shutting down mid-handler: requeue immediately so
            # another worker can pick the message up, regardless of
            # retry_on. Not a failure — log at info and do not count
            # toward the retry budget. nack(0) makes the message visible
            # at once (the broker's native delivery_count remains the
            # ceiling). Full-fleet deploys may briefly re-circulate it.
            log_ctx = {
                "event": LogEvent.WORKER_SHUTDOWN_REQUEUEING,
                "reason": str(exc),
            }
            logger.info(
                "Message ID: %(message_id)s. Worker shutting down;"
                " requeueing for another worker. Method: %(method)r.",
                log_ctx,
                extra=log_ctx,
            )
            await msg.nack(0)

        except RejectMessage as exc:
            self._log_rejection(msg, exc, ctx.max_attempts)
            await self._execute_reject_callbacks(msg, exc)
            await msg.reject()

        except Exception as exc:
            backoff = self._calculate_backoff(msg.delivery_count)
            log_ctx = {
                "event": LogEvent.PIPELINE_ERROR,
                "delay_seconds": backoff,
            }
            logger.error(
                "Unhandled pipeline error during message processing."
                " Method: %(method)r, Message ID: %(message_id)s."
                " Nacking with %(delay_seconds).1fs delay.",
                log_ctx,
                exc_info=exc,
                extra=log_ctx,
            )
            await msg.nack(backoff)

        else:
            if (
                response is not None
                and msg.correlation_id is not None
                and msg.reply_to
            ):
                response.headers.setdefault(
                    Header.TRACEPARENT,
                    ctx.trace.to_traceparent(),
                )
                try:
                    await self.broker.publish(
                        msg.reply_to,
                        response,
                        headers=response.headers,
                    )
                except Exception as exc:
                    backoff = self._calculate_backoff(msg.delivery_count)
                    log_ctx = {
                        "event": LogEvent.PUBLISH_RESPONSE_FAILED,
                        "delay_seconds": backoff,
                    }
                    logger.error(
                        "Failed to publish response to %(reply_to)r"
                        " for method %(method)r. Message ID: %(message_id)s."
                        " Nacking with %(delay_seconds).1fs delay.",
                        log_ctx,
                        exc_info=exc,
                        extra=log_ctx,
                    )
                    await msg.nack(backoff)
                    return

            await msg.ack()

    async def _guarded_process(
        self,
        msg: BrokerMessage,
        sem: asyncio.Semaphore,
    ) -> None:
        # Task creation inherits the parent's mutable context. Give each
        # delivery its own message, route, and attempt metadata.
        token = _planq_context.set(PlanqContext())
        try:
            await self._process_message(msg)
        except Exception as exc:
            logger.error(
                "Broker operation failed for method %(method)r."
                " Message ID: %(message_id)s."
                " Relying on broker's visibility timeout for redelivery.",
                exc_info=exc,
                extra={"event": LogEvent.BROKER_OPERATION_FAILED},
            )
        finally:
            _planq_context.reset(token)
            sem.release()

    async def _consume_queue(
        self,
        queue: str,
        sem: asyncio.Semaphore,
        shutdown_event: asyncio.Event,
        tg: asyncio.TaskGroup,
    ) -> None:
        """Consume messages from a single queue until shutdown.

        Races each ``broker.consume().__anext__()`` call against
        ``shutdown_event.wait()`` via
        :func:`asyncio.wait` so a ``stop()`` call can interrupt a
        poll blocked inside the broker (XREADGROUP, SQS long-poll,
        ``asyncio.Queue.get()``) without waiting for its timeout.

        Args:
            queue: Queue name to consume from.
            sem: Shared semaphore for concurrency control.
            shutdown_event: Event signaling graceful shutdown.
            tg: TaskGroup for spawning message processors.
        """
        consume_gen = self.broker.consume(
            queue, prefetch=self._settings.concurrency
        )
        shutdown_wait = asyncio.ensure_future(shutdown_event.wait())
        try:
            while True:
                next_msg = asyncio.ensure_future(consume_gen.__anext__())
                try:
                    await asyncio.wait(
                        (next_msg, shutdown_wait),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                except BaseException:
                    next_msg.cancel()
                    raise

                if not next_msg.done():
                    # Shutdown won the race: cancel the suspended
                    # poll and exit the loop. The generator's
                    # finally blocks run via aclose() below.
                    next_msg.cancel()
                    try:
                        await next_msg
                    except (
                        asyncio.CancelledError,
                        StopAsyncIteration,
                    ):
                        pass
                    return

                try:
                    msg = next_msg.result()
                except StopAsyncIteration:
                    return

                if shutdown_event.is_set():
                    # Shutdown landed between message arrival and
                    # dispatch. Return the message to the broker
                    # so another worker picks it up.
                    await msg.nack(0)
                    return

                await sem.acquire()
                tg.create_task(self._guarded_process(msg, sem))
        finally:
            if not shutdown_wait.done():
                shutdown_wait.cancel()
                try:
                    await shutdown_wait
                except asyncio.CancelledError:
                    pass
            await consume_gen.aclose()

    async def run(self, *queues: str) -> None:
        """Consume from multiple queues concurrently.

        Installs SIGINT/SIGTERM handlers that trigger a clean
        drain of in-flight messages before exiting (unless
        ``install_signal_handlers=False`` was passed to the
        constructor). Shuts down the process pool (if any) after
        the event loop exits. A consumer instance is single-use:
        a second call to ``run()`` on the same instance is not
        supported.

        Args:
            queues: Queue names to consume from.
        """
        # Clear any process-wide shutdown flag left by a prior run so a
        # fresh run does not start in a shutting-down state.
        reset_shutdown()

        loop = asyncio.get_running_loop()
        if self._install_signal_handlers:
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, self._initiate_shutdown)

        # Create the heartbeat file up front, before the potentially slow
        # broker connect below.
        if self._settings.heartbeat_file:
            self._write_heartbeat(self._settings.heartbeat_file)

        try:
            async with self.broker:
                async with asyncio.TaskGroup() as tg:
                    sem = asyncio.Semaphore(self._settings.concurrency)
                    for queue in queues:
                        tg.create_task(
                            self._consume_queue(
                                queue,
                                sem,
                                self._shutdown_event,
                                tg,
                            )
                        )
                    if self._heartbeat_enabled():
                        tg.create_task(
                            self._heartbeat_loop(),
                            name="planq-heartbeat",
                        )
        finally:
            if self._pool is not None:
                self._pool.shutdown(wait=True)
