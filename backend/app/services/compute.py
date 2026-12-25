"""The parallel integral of the card function (DPC lab 2): jobs, processes, cancellation.

Scheme of a computation:
  sequential part (the parent): check the parameters, divide 0..n into `workers` ranges, start
      the processes, wait, add the local sums with math.fsum, compare with the reference;
  parallel part (the processes): the local sum of a range, no shared state (mode local).
The modes `lock` and `none` use ONE shared accumulator instead (the experiment on lost updates).
A job runs in a thread of the api process, so the event loop stays free for other requests.
"""

import asyncio
import math
import multiprocessing as mp
import os
import threading
import time
import uuid
from dataclasses import dataclass
from multiprocessing.context import BaseContext
from multiprocessing.process import BaseProcess
from typing import Any

from ..core import config
from ..core.jsonlog import log
from ..core.problems import Problem
from ..domain import integrate
from ..domain.integrate import Model
from ..models.generated import ComputeRequest
from ..workers.compute_parts import Part, integrate_part

KEEP_JOBS = 200


@dataclass(frozen=True)
class Params:
    a: float
    b: float
    n: int
    workers: int
    method: str
    order: str
    mode: str
    sync_every: int
    p_max: float
    tau: float
    start_method: str

    def model(self) -> Model:
        return Model(self.a, (self.b - self.a) / self.n, self.p_max, self.tau)


def _params(request: ComputeRequest) -> Params:
    """Defaults of the settings and the rules that connect several fields (422)."""
    params = Params(
        a=0.0 if request.a is None else request.a,
        b=1.0 if request.b is None else request.b,
        n=request.n,
        workers=request.workers or 1,
        method=request.method or "midpoint",
        order=request.order or "forward",
        mode=request.mode or "local",
        sync_every=request.sync_every or 1,
        p_max=request.p_max or config.P_MAX_KW,
        tau=request.tau or config.TAU_H,
        start_method=request.start_method or config.COMPUTE_START,
    )
    error = integrate.parameter_error(params.a, params.b, params.n, params.method, params.mode)
    if error:
        raise Problem(422, "invalid-request", "Invalid request data", errors=[{"field": "body", "message": error}])
    return params


class Job:
    def __init__(self, params: Params) -> None:
        self.id = uuid.uuid4().hex[:12]
        self.params = params
        self.state = "running"
        self.result: dict[str, Any] | None = None
        self.error: str | None = None
        self.processes: list[BaseProcess] = []
        # Kept until the job object is dropped: with the spawn method a child opens these named
        # semaphores while it starts, after the parent has already left the launching function.
        self.cancel: Any = None  # multiprocessing Event: the parts check it between portions
        self.lock: Any = None  # multiprocessing Lock of the mode `lock`
        self.cancel_at: float | None = None
        self.stopped_after_s: float | None = None
        self.done = threading.Event()

    def view(self) -> dict[str, Any]:
        active = sum(1 for process in self.processes if process.is_alive()) if self.state == "running" else 0
        return {
            "id": self.id,
            "state": self.state,
            "active_parts": active,
            "result": self.result,
            "error": self.error,
            "stopped_after_s": self.stopped_after_s,
        }

    def close(self, state: str, error: str | None = None) -> None:
        self.state, self.error = state, error
        self.done.set()


_jobs: dict[str, Job] = {}


def start(request: ComputeRequest) -> Job:
    job = Job(_params(request))
    _jobs[job.id] = job
    while len(_jobs) > KEEP_JOBS:
        _jobs.pop(next(iter(_jobs)))
    threading.Thread(target=_guarded, args=(job,), name=f"compute-{job.id}", daemon=True).start()
    return job


async def finished(job: Job) -> dict[str, Any]:
    """The synchronous mode of POST /v1/compute: wait for the job without blocking the event loop."""
    await asyncio.to_thread(job.done.wait)
    if job.state == "failed":
        raise Problem(500, "compute-failed", "Computation failed", job.error)
    return job.view()


def get(job_id: str) -> Job:
    job = _jobs.get(job_id)
    if job is None:
        raise Problem(404, "not-found", "No such computation")
    return job


def cancel(job_id: str) -> Job:
    """The parts check the signal between portions and stop; a cancelled job gives no result."""
    job = get(job_id)
    if job.state == "running" and job.cancel_at is None and job.cancel is not None:
        job.cancel_at = time.monotonic()
        job.cancel.set()
    return job


# ---- the job thread -----------------------------------------------------------------------------


def _guarded(job: Job) -> None:
    """A job never stays `running` after its thread has ended."""
    try:
        _run(job)
    except Exception as error:
        log("compute.error", id=job.id, error=type(error).__name__, detail=str(error)[:200])
        job.close("failed", f"{type(error).__name__}: {error}")


def _run(job: Job) -> None:
    started = time.monotonic()
    context = mp.get_context(job.params.start_method)
    shared = context.RawValue("d", 0.0) if job.params.mode != "local" else None
    receivers = _launch(job, context, shared)
    launched = time.monotonic()
    replies = _collect(job, receivers)

    if job.cancel_at is not None:
        job.stopped_after_s = round(time.monotonic() - job.cancel_at, 3)
        log("compute.cancelled", id=job.id, stopped_after_s=job.stopped_after_s)
        return job.close("cancelled")
    failed = [reply["error"] for reply in replies if "error" in reply]
    if failed or any(reply["sum"] is None for reply in replies):
        return job.close("failed", "; ".join(failed) or "no result")

    value = shared.value if shared is not None else math.fsum(reply["sum"] for reply in replies)
    job.result = _result(job.params, value, replies, started, launched)
    log("compute.done", id=job.id, workers=job.params.workers, n=job.params.n, wall_s=job.result["wall_s"])
    job.close("done")


def _launch(job: Job, context: BaseContext, shared: Any) -> list[Any]:
    """Creates one process per range and starts them all; returns the reading ends of the pipes."""
    params = job.params
    job.cancel = context.Event()
    job.lock = context.Lock() if params.mode == "lock" else None
    pipes = []
    for lo, hi in integrate.split(params.n, params.workers, params.method):
        part = Part(
            lo, hi, params.model(), params.method, params.order, params.mode, params.sync_every, config.COMPUTE_PORTION
        )
        receiver, sender = context.Pipe(duplex=False)
        process = context.Process(target=integrate_part, args=(sender, part, job.cancel, shared, job.lock), daemon=True)
        job.processes.append(process)
        pipes.append((receiver, sender))
    for process in job.processes:
        process.start()
    for _, sender in pipes:
        sender.close()  # the parent keeps only the reading ends
    return [receiver for receiver, _ in pipes]


def _collect(job: Job, receivers: list[Any]) -> list[dict[str, Any]]:
    replies: list[dict[str, Any]] = []
    try:
        for receiver in receivers:
            replies.append(receiver.recv())
    except EOFError:
        replies.append({"error": "a worker process died"})
    for process in job.processes:
        process.join()
    return replies


def _result(params: Params, value: float, replies: list[dict], started: float, launched: float) -> dict[str, Any]:
    exact = integrate.reference(params.a, params.b, params.p_max, params.tau)
    error = abs(value - exact)
    finished_at = time.monotonic()
    last_end = max(reply["end"] for reply in replies)
    return {
        "value": value,
        "reference": exact,
        "error": error,
        "relative_error": error / abs(exact),
        "within_tolerance": error <= integrate.RELATIVE_TOLERANCE * abs(exact),
        "tolerance_relative": integrate.RELATIVE_TOLERANCE,
        "wall_s": round(finished_at - started, 6),
        "workers": params.workers,
        "n": params.n,
        "method": params.method,
        "order": params.order,
        "mode": params.mode,
        "start_method": params.start_method,
        "cpus_visible": os.cpu_count(),
        # what wall_s consists of
        "timing": {
            "launch_s": round(launched - started, 6),  # creating and starting the processes (parent side)
            "first_begin_s": round(min(reply["begin"] for reply in replies) - started, 6),
            "last_begin_s": round(max(reply["begin"] for reply in replies) - started, 6),
            "compute_s": [round(reply["end"] - reply["begin"], 6) for reply in replies],
            "last_end_s": round(last_end - started, 6),
            "collect_s": round(finished_at - last_end, 6),
        },
        "ranges": integrate.split(params.n, params.workers, params.method),
    }
