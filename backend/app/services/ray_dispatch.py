"""Processing of the accepted requests by Ray tasks (DPC lab 3, EXECUTION=ray).

One dispatcher takes requests from the bounded queue of lab 1 and submits Ray tasks, at most
IN_FLIGHT_LIMIT unfinished at a time: while there is no free slot the requests stay in the
queue, and a full queue answers 429. Every result is handled when it is ready, not in
submission order. The task only delivers the effect; the resource is changed by the receiver.
"""

import asyncio
from typing import TYPE_CHECKING

import ray

from ..core import config, metrics
from ..core.jsonlog import log
from ..domain import session_start as rules
from ..workers import ray_tasks

if TYPE_CHECKING:
    from .pipeline import Item, Pipeline

RECONNECT_S = 3


class RayDispatcher:
    def __init__(self, pipeline: Pipeline) -> None:
        self.pipeline = pipeline
        self.limit = asyncio.Semaphore(config.IN_FLIGHT_LIMIT)
        self.running: set[asyncio.Task] = set()
        self.in_flight = 0
        self.in_flight_max = 0
        self.submitted = 0
        metrics.gauge("ray_in_flight", lambda: self.in_flight)
        metrics.gauge("ray_in_flight_max", lambda: self.in_flight_max)
        metrics.gauge("ray_submitted", lambda: self.submitted)

    async def run(self) -> None:
        await self._connect()
        while True:
            await self.limit.acquire()  # no free slot: requests wait in the bounded queue
            item = await self.pipeline.queue.get()
            if not await self._submit(item):
                self.limit.release()
                self.pipeline.queue.task_done()

    async def _connect(self) -> None:
        while True:
            try:
                await asyncio.to_thread(ray.init, address=config.RAY_ADDRESS, logging_level="WARNING")
                log("ray.connected", address=config.RAY_ADDRESS)
                return
            except Exception as error:  # the cluster may still be starting
                log("ray.connect_failed", error=type(error).__name__, detail=str(error)[:200])
                await asyncio.sleep(RECONNECT_S)

    async def _submit(self, item: Item) -> bool:
        """True: a task is running and `_result` will free the slot and the place in the queue."""
        if not await self.pipeline.begin(item):
            return False
        try:
            slow_ms = rules.slow_call_ms(item.id, config.SLOW_MIN_MS, config.SLOW_MAX_MS)
            ref = ray_tasks.start_session.remote(
                item.id, item.station_id, item.kw, slow_ms, config.API_INTERNAL_URL, config.API_TOKEN
            )
        except Exception as error:
            await self.pipeline.fail(item, error, "ray.submit_failed")
            return False
        self.in_flight += 1
        self.submitted += 1
        self.in_flight_max = max(self.in_flight_max, self.in_flight)
        task = asyncio.create_task(self._result(item, ref))
        self.running.add(task)
        task.add_done_callback(self.running.discard)
        return True

    async def _result(self, item: Item, ref: ray.ObjectRef) -> None:
        """Runs for every task separately: the first ready result is handled first."""
        self.pipeline.processing += 1
        try:
            decision = ray_tasks.as_decision(await asyncio.wrap_future(ref.future()))
            await self.pipeline.finish(item, rules.final_state(decision), decision.reason)
        except Exception as error:  # the retries are exhausted or the task failed
            await self.pipeline.fail(item, error, "ray.task_failed")
        finally:
            self.pipeline.processing -= 1
            self.in_flight -= 1
            self.limit.release()
            self.pipeline.queue.task_done()
