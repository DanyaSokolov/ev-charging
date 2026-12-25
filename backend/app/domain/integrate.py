"""Numerical integration of the card function (DPC lab 2). Pure functions, standard library only:
the worker processes import this module, so it must stay light.

    P(t) = P_max / (1 + t / tau), kW, t in hours;  integral over [a, b] = energy of a session, kWh
    reference:  P_max * tau * ln((1 + b / tau) / (1 + a / tau))

The interval [a, b] is divided into n equal parts with the nodes x_i = a + i * h. A worker gets
the half-open range of parts [lo, hi); the ranges of all workers cover 0..n without gaps and
overlaps, so the local sums add up to the composite rule on the whole interval.
"""

import math
from dataclasses import dataclass
from typing import Any

RELATIVE_TOLERANCE = 1e-6  # the documented tolerance of the check against the reference


@dataclass(frozen=True)
class Model:
    """The function of the card and the grid: P(t) = p_max / (1 + t / tau) on nodes a + i * h."""

    a: float
    h: float
    p_max: float
    tau: float

    def value(self, position: float) -> float:
        return self.p_max / (1.0 + (self.a + position * self.h) / self.tau)


def reference(a: float, b: float, p_max: float, tau: float) -> float:
    return p_max * tau * math.log((1 + b / tau) / (1 + a / tau))


def parameter_error(a: float, b: float, n: int, method: str, mode: str) -> str | None:
    """Rules that connect several parameters; None means the request is consistent."""
    if not 0 <= a < b:
        return "потрібно 0 <= a < b"
    if method == "simpson" and n % 2:
        return "метод Сімпсона потребує парного n"
    if mode != "local" and method != "midpoint":
        return "режими спільної суми працюють лише з методом midpoint"
    return None


def split(n: int, workers: int, method: str) -> list[tuple[int, int]]:
    """Ranges of parts for the workers. For Simpson's rule the borders are even numbers."""
    step = 2 if method == "simpson" else 1
    units = n // step
    borders = [step * (units * k // workers) for k in range(workers + 1)]
    return [(borders[k], borders[k + 1]) for k in range(workers)]


def _points(model: Model, first: int, count: int, stride: int, shift: float, order: str) -> float:
    """Sum of P at the positions i + shift for i = first, first + stride, ... (count points).
    The hot loop of the lab: the formula is written in place, a call per point would double the time."""
    if count <= 0:
        return 0.0
    indices = range(first, first + count * stride, stride)
    if order == "kahan":
        return _kahan(model, indices, shift)
    a, h, p_max, tau = model.a, model.h, model.p_max, model.tau
    total = 0.0
    for i in reversed(indices) if order == "reverse" else indices:
        total += p_max / (1.0 + (a + (i + shift) * h) / tau)
    return total


def _kahan(model: Model, indices: range, shift: float) -> float:
    """Compensated summation: `carry` keeps the low bits lost by every addition."""
    a, h, p_max, tau = model.a, model.h, model.p_max, model.tau
    total = carry = 0.0
    for i in indices:
        term = p_max / (1.0 + (a + (i + shift) * h) / tau) - carry
        new_total = total + term
        carry = (new_total - total) - term
        total = new_total
    return total


def _rule(method: str, model: Model, lo: int, hi: int) -> tuple[list[tuple[int, int, int, float, float]], float, float]:
    """-> (groups of points (first, count, stride, shift, weight), sum of the edge terms, step factor)."""
    if method == "midpoint":
        return [(lo, hi - lo, 1, 0.5, 1.0)], 0.0, model.h
    if method == "trapezoid":
        return [(lo + 1, hi - lo - 1, 1, 0.0, 1.0)], 0.5 * (model.value(lo) + model.value(hi)), model.h
    if method == "simpson":
        pairs = (hi - lo) // 2
        groups = [(lo + 1, pairs, 2, 0.0, 4.0), (lo + 2, pairs - 1, 2, 0.0, 2.0)]
        return groups, model.value(lo) + model.value(hi), model.h / 3.0
    raise ValueError(f"unknown method {method}")


def part_sum(
    method: str, model: Model, lo: int, hi: int, order: str = "forward", portion: int = 200_000, cancel: Any = None
) -> float | None:
    """Local sum of one worker for the parts [lo, hi), already multiplied by the step factor.
    Works in portions and checks the cancel signal between them; None means cancelled."""
    if hi <= lo:
        return 0.0
    groups, edge, factor = _rule(method, model, lo, hi)
    partials = [edge]
    for first, count, stride, shift, weight in groups:
        done = 0
        while done < count:
            if cancel is not None and cancel.is_set():
                return None
            size = min(portion, count - done)
            partials.append(weight * _points(model, first + done * stride, size, stride, shift, order))
            done += size
    return math.fsum(partials) * factor


def part_shared(model: Model, lo: int, hi: int, shared: Any, lock: Any, sync_every: int = 1) -> None:
    """The midpoint rule with ONE shared accumulator for all processes.
    lock is None: `shared.value += x` is read-modify-write without synchronisation, updates of
    other processes made between the read and the write are lost. With a lock the same update
    is a critical section."""
    a, h, p_max, tau = model.a, model.h, model.p_max, model.tau
    acc = 0.0
    pending = 0
    for i in range(lo, hi):
        acc += p_max / (1.0 + (a + (i + 0.5) * h) / tau) * h
        pending += 1
        if pending == sync_every:
            _add_shared(shared, lock, acc)
            acc, pending = 0.0, 0
    if pending:
        _add_shared(shared, lock, acc)


def _add_shared(shared: Any, lock: Any, amount: float) -> None:
    if lock is None:
        shared.value += amount
        return
    with lock:
        shared.value += amount
