"""Deterministic key/id generation helpers."""

import math
from typing import List, Optional


def make_id_sequence(base: int, n: int, step: int = 1) -> List[int]:
    """Return a deterministic list of n ids starting at base."""
    return [base + i * step for i in range(n)]


def offset_for_day(day_index: int, max_per_day: int) -> int:
    """Return the id-space offset for a given day index."""
    return day_index * max_per_day


def max_per_day(total: int, n_days: int, slack_factor: int = 2) -> int:
    """Compute a per-day id ceiling that leaves room for updates.

    Returns max(1, ceil(total / max(1, n_days)) * slack_factor).
    """
    return max(1, math.ceil(total / max(1, n_days)) * slack_factor)


def id_space_bounds(base: int, capacity: int) -> tuple:
    """Return (inclusive start, exclusive end) for an id space."""
    return base, base + capacity
