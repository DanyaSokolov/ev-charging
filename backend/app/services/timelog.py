"""Time marks of the accepted requests by the monotonic clock (DPC lab 1).

Four marks of a request: arrived, processing started, processing finished, the final state was
first given to a client through GET. Until the result is read there is no delivery mark.
The percentiles are intervals of the DOMAIN request, not of an HTTP answer; the sample is the
last SAMPLE finished requests of this process.
"""

import statistics
import time
from collections import deque
from dataclasses import dataclass

SAMPLE = 5000
KEEP_MARKS = 20_000  # delivery marks are kept for the most recent requests only


@dataclass
class Marks:
    arrived: float
    started: float | None = None
    finished: float | None = None
    delivered: float | None = None

    def queue_ms(self) -> float:
        return (self.started - self.arrived) * 1000

    def process_ms(self) -> float:
        return (self.finished - self.started) * 1000

    def deliver_ms(self) -> float:
        return (self.delivered - self.finished) * 1000

    def ordered(self) -> bool:
        return self.arrived <= self.started <= self.finished <= self.delivered


class TimeLog:
    def __init__(self) -> None:
        self.marks: dict[str, Marks] = {}
        self.order_violations = 0
        names = ("queue_wait", "processing", "accept_to_final", "delivery_wait")
        self.samples: dict[str, deque[float]] = {name: deque(maxlen=SAMPLE) for name in names}

    def accepted(self, request_id: str, marks: Marks) -> None:
        self.marks[request_id] = marks
        while len(self.marks) > KEEP_MARKS:
            self.marks.pop(next(iter(self.marks)))

    def finished(self, marks: Marks) -> None:
        marks.finished = time.monotonic()
        self.samples["queue_wait"].append(marks.queue_ms())
        self.samples["processing"].append(marks.process_ms())
        self.samples["accept_to_final"].append(marks.queue_ms() + marks.process_ms())

    def delivered(self, request_id: str) -> tuple[Marks | None, bool]:
        """Called when a GET returns the final state. -> (marks, True if this GET is the first one)."""
        marks = self.marks.get(request_id)
        if marks is None or marks.finished is None or marks.delivered is not None:
            return marks, False
        marks.delivered = time.monotonic()
        self.samples["delivery_wait"].append(marks.deliver_ms())
        if not marks.ordered():
            self.order_violations += 1
        return marks, True

    def percentiles(self) -> dict[str, dict[str, float | int | None]]:
        return {name: _summary(list(values)) for name, values in self.samples.items()}


def _summary(values: list[float]) -> dict[str, float | int | None]:
    if len(values) < 2:
        return {"n": len(values), "p50": None, "p95": None, "p99": None}
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    return {"n": len(values), "p50": round(cuts[49], 1), "p95": round(cuts[94], 1), "p99": round(cuts[98], 1)}
