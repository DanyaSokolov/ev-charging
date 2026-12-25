"""Histogram of the session energy, kWh (DPC lab 2, the domain quantity of the card). Pure functions."""

import math

POWERS_KW = (7, 11, 22, 50, 150, 350)


def session_energy_kwh(index: int, seed: int) -> float:
    """Energy of the synthetic session number `index`. The pseudo-random parameters depend only
    on (seed, index), never on the process: the result cannot depend on the number of processes."""
    x = (index * 6364136223846793005 + seed * 1442695040888963407 + 1013904223) & 0xFFFFFFFFFFFFFFFF
    x ^= x >> 33
    x = (x * 0xFF51AFD7ED558CCD) & 0xFFFFFFFFFFFFFFFF
    x ^= x >> 33
    p_max = POWERS_KW[x % len(POWERS_KW)]
    tau = 0.3 + ((x >> 8) % 1000) / 1000  # 0.3 .. 1.3 h
    hours = 0.1 + ((x >> 24) % 2000) / 1000  # 0.1 .. 2.1 h
    return p_max * tau * math.log(1 + hours / tau)


def count_part(lo: int, hi: int, seed: int, bin_kwh: float) -> dict[int, int]:
    """Local dictionary of one process: bin number -> sessions with indices lo..hi-1."""
    local: dict[int, int] = {}
    for index in range(lo, hi):
        key = int(session_energy_kwh(index, seed) // bin_kwh)
        local[key] = local.get(key, 0) + 1
    return local


def merge(parts: list[dict[int, int]]) -> dict[int, int]:
    merged: dict[int, int] = {}
    for part in parts:
        for key, count in part.items():
            merged[key] = merged.get(key, 0) + count
    return merged


def labelled(merged: dict[int, int], bin_kwh: float) -> dict[str, int]:
    """Bins in ascending order with their borders as text: "0-10", "10-20", ..."""
    return {f"{key * bin_kwh:g}-{(key + 1) * bin_kwh:g}": merged[key] for key in sorted(merged)}
