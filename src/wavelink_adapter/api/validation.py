"""Validation for the required arguments of mixer and device controls."""

import math


def flag(value: bool, name: str) -> bool:
    if not isinstance(value, bool):
        raise TypeError(f"{name} must be a bool")
    return value


def normalized_level(value: float) -> float:
    """Clamp numeric controls without accepting boolean or textual input."""
    if type(value) not in (int, float):
        raise TypeError("level must be an int or float")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("level must be finite")
    if value <= 0:
        return 0.0
    if value >= 1:
        return 1.0
    return float(value)
