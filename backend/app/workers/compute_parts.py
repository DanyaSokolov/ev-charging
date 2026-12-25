"""Entry points of the worker processes of DPC lab 2. Imported by the child processes, so this
module depends only on the pure domain code and the standard library.

Processes, not threads: the integration loop is pure Python and the GIL would not let threads
use several cores. The processes share no memory, so every local result goes back through a pipe.
"""

import time
from dataclasses import dataclass
from typing import Any

from ..domain import histogram, integrate
from ..domain.integrate import Model


@dataclass(frozen=True)
class Part:
    """The work of one process: the parts [lo, hi) of the grid and how to add them up."""

    lo: int
    hi: int
    model: Model
    method: str
    order: str
    mode: str  # local | lock | none
    sync_every: int
    portion: int


def integrate_part(pipe: Any, part: Part, cancel: Any, shared: Any, lock: Any) -> None:
    """Computes and sends {sum, begin, end} to the parent; sum is None after a cancellation.
    time.monotonic() is the clock of the machine: marks of different processes compare."""
    begin = time.monotonic()
    try:
        if part.mode == "local":
            local = integrate.part_sum(part.method, part.model, part.lo, part.hi, part.order, part.portion, cancel)
        else:
            integrate.part_shared(part.model, part.lo, part.hi, shared, lock, part.sync_every)
            local = 0.0
        pipe.send({"sum": local, "begin": begin, "end": time.monotonic()})
    except BaseException as error:  # the parent must learn about the failure
        pipe.send({"error": f"{type(error).__name__}: {error}"})
    finally:
        pipe.close()


def histogram_part(pipe: Any, lo: int, hi: int, seed: int, bin_kwh: float) -> None:
    try:
        pipe.send(histogram.count_part(lo, hi, seed, bin_kwh))
    finally:
        pipe.close()
