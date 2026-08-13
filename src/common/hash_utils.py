"""Deterministic hash-based attribute selection helpers.

Pure functions (no Spark dependency) and Spark Column builders (lazily import
pyspark) are co-located. Unit tests that run without Spark should import only
the pure functions.
"""

from typing import List, Tuple, Any


def choice_from_hash(key: int, seed: int, choices: List[Any]) -> Any:
    """Deterministically choose an item from a list using xxhash-like logic.

    This uses Python's built-in hash for portability; Spark notebooks use
    F.xxhash64 for distributed consistency. The function is intended for unit
    tests and local validation, not for exact Spark value reproduction.
    """
    if not choices:
        raise ValueError("choices must not be empty")
    idx = abs(hash((key, seed))) % len(choices)
    return choices[idx]


def weighted_choice(u: float, weights: List[Tuple[str, float]]) -> str:
    """Return a category label from a weighted distribution.

    `u` is assumed uniform in [0, 1). `weights` is a list of (label, probability).
    The last weight is treated as the catch-all remainder.
    """
    cumulative = 0.0
    for label, w in weights:
        cumulative += w
        if u < cumulative:
            return label
    return weights[-1][0]


def choice_col(hash_col, choices: List[Any]):
    """Spark Column expression that picks from `choices` by pmod of a hash.

    Lazily imports pyspark so the module is importable without Spark.
    """
    from pyspark.sql import functions as F
    return F.element_at(F.array(*[F.lit(c) for c in choices]),
                        (F.pmod(hash_col, F.lit(len(choices))).cast("int") + 1))


def weighted_status_col(u_col, weights: List[Tuple[str, float]]):
    """Spark Column expression for a weighted categorical status.

    Lazily imports pyspark so the module is importable without Spark.
    """
    from pyspark.sql import functions as F
    expr = F.lit(weights[-1][0])
    cumulative = 0.0
    for status, w in weights:
        cumulative += w
        expr = F.when(u_col < cumulative, F.lit(status)).otherwise(expr)
    return expr
