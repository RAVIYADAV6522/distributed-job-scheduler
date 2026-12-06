"""Retry delay: min(cap, base * 2^(N-1)) scaled by jitter in [jitter_min, 1]."""

from __future__ import annotations

import random

from app.config import Settings


def backoff_ceiling(attempt: int, settings: Settings) -> float:
    """Un-jittered delay before attempt `attempt + 1`, i.e. after `attempt`
    failures. attempt is 1-based (first failure -> attempt=1 -> base)."""
    n = max(attempt, 1)
    # Avoid float overflow for huge exponents; cap applies anyway.
    exp = min(n - 1, 62)
    return min(settings.backoff_cap_seconds, settings.backoff_base_seconds * (2**exp))


def backoff_delay(attempt: int, settings: Settings, rng: random.Random | None = None) -> float:
    ceiling = backoff_ceiling(attempt, settings)
    r = (rng or random).uniform(settings.backoff_jitter_min, 1.0)
    return ceiling * r
