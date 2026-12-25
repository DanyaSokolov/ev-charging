"""The bounded queue and the worker pool of the accepted requests (DPC lab 1).

Execution model: one event loop (asyncio). The route puts an accepted request into a bounded
`asyncio.Queue(maxsize=QUEUE_CAPACITY)`; exactly WORKERS coroutines take requests from it.
A worker with an empty queue waits inside `queue.get()`: the coroutine is suspended on a future
and the event loop stays free. The slow call is awaited outside the critical section, so it
blocks neither the acceptance of other requests nor the other workers.

With EXECUTION=ray the same queue is drained by the Ray dispatcher (ray_dispatch.py) instead
of the local pool.
"""

import asyncio
import signal
import time
from dataclasses import dataclass, field

from ..core import config, db, lifecycle, metrics
from ..core.jsonlog import log
from ..core.problems import Problem
from ..domain import session_start as rules
from ..repositories import session_starts as repo
from . import power
from .timelog import Marks, TimeLog


@dataclass
class Item:
    id: str
    station_id: str
    kw: int
    marks: Marks
    # set by the route: True - the request is stored and must be processed; False - drop the place
    persisted: asyncio.Future = field(default_factory=lambda: asyncio.get_running_loop().create_future())


class Pipeline:
    def __init__(self) -> None:
        self.queue: asyncio.Queue[Item] = asyncio.Queue(maxsize=config.QUEUE_CAPACITY)
        self.tasks: list[asyncio.Task] = []
        self.timelog = TimeLog()
        self.processing = 0
        self.rejected = 0  # answers 429: the request was not accepted into the queue
        self.accepted = 0
        self.finished = 0
        self.draining = False

    # ---- start and stop -------------------------------------------------------------------
    async def start(self) -> None:
        if config.EXECUTION == "ray":
            from .ray_dispatch import RayDispatcher  # ray is imported only in this mode

            self.tasks.append(asyncio.create_task(RayDispatcher(self).run(), name="ray-dispatcher"))
        else:
            for number in range(config.WORKERS):  # exactly WORKERS workers
                self.tasks.append(asyncio.create_task(self._worker(number), name=f"worker-{number}"))
        self._register_metrics()
        log(
            "pipeline.started",
            execution=config.EXECUTION,
            workers=config.WORKERS,
            queue_capacity=config.QUEUE_CAPACITY,
            resource_mode=config.RESOURCE_MODE,
            in_flight_limit=config.IN_FLIGHT_LIMIT,
        )

    def _register_metrics(self) -> None:
        metrics.gauge("queue_length", self.queue.qsize)
        metrics.gauge("queue_capacity", lambda: config.QUEUE_CAPACITY)
        metrics.gauge("workers", lambda: 0 if config.EXECUTION == "ray" else config.WORKERS)
        metrics.gauge("processing", lambda: self.processing)
        metrics.gauge("rejected", lambda: self.rejected)
        metrics.gauge("accepted", lambda: self.accepted)
        metrics.gauge("finished", lambda: self.finished)
        metrics.gauge("order_violations", lambda: self.timelog.order_violations)
        metrics.gauge("domain_ms", self.timelog.percentiles)

    def install_sigterm(self) -> None:
        """Graceful shutdown: on SIGTERM first stop accepting (503), finish everything accepted,
        write the log, and only then let uvicorn stop. uvicorn's own handler would close the
        listener at once and cancel the workers."""
        loop = asyncio.get_running_loop()
        uvicorn_handler = signal.getsignal(signal.SIGTERM)

        async def drain() -> None:
            log("shutdown.signal", queue_length=self.queue.qsize(), processing=self.processing)
            await self.queue.join()
            log("shutdown.drained", accepted=self.accepted, finished=self.finished, rejected=self.rejected)
            if callable(uvicorn_handler):
                uvicorn_handler(signal.SIGTERM, None)

        def on_term() -> None:
            if not self.draining:
                self.draining = True
                lifecycle.start_draining()
                self.tasks.append(asyncio.create_task(drain(), name="drain"))

        loop.add_signal_handler(signal.SIGTERM, on_term)

    async def stop(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    # ---- acceptance -----------------------------------------------------------------------
    def reserve(self, request_id: str, station_id: str, kw: int) -> Item:
        """Take a place in the queue or refuse at once. `put_nowait` checks the capacity and
        inserts in one step of the event loop: there is no separate 'is there room?' check."""
        item = Item(request_id, station_id, kw, Marks(arrived=time.monotonic()))
        try:
            self.queue.put_nowait(item)
        except asyncio.QueueFull:
            self.rejected += 1
            raise Problem(
                429,
                "queue-full",
                "Queue is full",
                f"У черзі вже {config.QUEUE_CAPACITY} запитів; повторіть пізніше",
                headers={"Retry-After": str(self._retry_after())},
            ) from None
        return item

    def _retry_after(self) -> int:
        parallel = config.IN_FLIGHT_LIMIT if config.EXECUTION == "ray" else config.WORKERS
        return rules.retry_after_s(self.queue.qsize(), parallel, config.SLOW_MIN_MS, config.SLOW_MAX_MS)

    def admit(self, item: Item) -> None:
        """The request is stored: the worker that holds its place may process it."""
        self.timelog.accepted(item.id, item.marks)
        self.accepted += 1
        item.persisted.set_result(True)

    @staticmethod
    def drop(item: Item) -> None:
        """Nothing to process (a repeat or a refused request): the worker frees the reserved place."""
        if not item.persisted.done():
            item.persisted.set_result(False)

    # ---- processing -----------------------------------------------------------------------
    async def begin(self, item: Item) -> bool:
        if not await item.persisted:
            return False
        item.marks.started = time.monotonic()
        async with db.connection() as conn:
            await repo.mark_processing(conn, item.id, config.EXECUTION)
        return True

    async def finish(self, item: Item, state: str, reason: str | None) -> None:
        self.timelog.finished(item.marks)
        queue_ms, process_ms = item.marks.queue_ms(), item.marks.process_ms()
        try:
            async with db.connection() as conn:
                await repo.mark_final(conn, item.id, state, reason, queue_ms, process_ms)
        finally:
            self.finished += 1
        log(
            "request.final",
            id=item.id,
            state=state,
            reason=reason,
            queue_ms=round(queue_ms, 1),
            process_ms=round(process_ms, 1),
        )

    async def fail(self, item: Item, error: Exception, event: str) -> None:
        """A processing error: the request still reaches a final state (failed)."""
        log(event, id=item.id, error=type(error).__name__, detail=str(error)[:200])
        await self.finish(item, "failed", type(error).__name__)

    async def _worker(self, number: int) -> None:
        while True:
            item = await self.queue.get()  # an idle worker waits here without blocking the loop
            try:
                if await self.begin(item):
                    await self._process(item)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                log("worker.error", worker=number, error=type(error).__name__, detail=str(error)[:200])
            finally:
                self.queue.task_done()

    async def _process(self, item: Item) -> None:
        self.processing += 1
        try:
            slow_ms = rules.slow_call_ms(item.id, config.SLOW_MIN_MS, config.SLOW_MAX_MS)
            await asyncio.sleep(slow_ms / 1000)  # the command to the station controller, outside the critical section
            decision = await power.apply_effect(item.id, item.station_id, item.kw)
            await self.finish(item, rules.final_state(decision), decision.reason)
        except Exception as error:
            await self.fail(item, error, "request.error")
        finally:
            self.processing -= 1


pipeline = Pipeline()
