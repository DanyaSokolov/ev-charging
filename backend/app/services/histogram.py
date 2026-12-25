"""Parallel histogram of the session energy (DPC lab 2): every process counts into a local
dictionary, the dictionaries are merged at the end. The result equals the sequential one."""

import asyncio
import multiprocessing as mp
import time
from typing import Any

from ..core import config
from ..domain import histogram
from ..workers.compute_parts import histogram_part


async def build(sessions: int, workers: int, bin_kwh: float, seed: int) -> dict[str, Any]:
    return await asyncio.to_thread(_build, sessions, workers, bin_kwh, seed)


def _build(sessions: int, workers: int, bin_kwh: float, seed: int) -> dict[str, Any]:
    started = time.monotonic()
    context = mp.get_context(config.COMPUTE_START)
    borders = [sessions * k // workers for k in range(workers + 1)]
    receivers, processes = [], []
    for k in range(workers):
        receiver, sender = context.Pipe(duplex=False)
        process = context.Process(
            target=histogram_part, args=(sender, borders[k], borders[k + 1], seed, bin_kwh), daemon=True
        )
        process.start()
        sender.close()
        receivers.append(receiver)
        processes.append(process)
    merged = histogram.merge([receiver.recv() for receiver in receivers])
    for process in processes:
        process.join()
    return {
        "quantity": "session energy, kWh",
        "sessions": sessions,
        "workers": workers,
        "bin_kwh": bin_kwh,
        "seed": seed,
        "histogram": histogram.labelled(merged, bin_kwh),
        "total": sum(merged.values()),
        "wall_s": round(time.monotonic() - started, 4),
    }
