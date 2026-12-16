from __future__ import annotations

import math

from p2p.tunnel.relay_profiles import RelayProfile


SUCCESS_WEIGHT = 0.5

LATENCY_WEIGHT = 0.3

FAILURE_WEIGHT = 0.2

REFERENCE_LATENCY_MS = 100.0

UNKNOWN_SUCCESS_EMA = 0.5

UNKNOWN_LATENCY_MS = 100.0


def calculate_relay_rating(
    profile: RelayProfile | None,
) -> float:
    """Calculate a normalized relay rating in [0, 1]."""

    if profile is not None:

        if not isinstance(profile, RelayProfile):

            raise TypeError("Invalid relay profile")

    success = UNKNOWN_SUCCESS_EMA

    latency = UNKNOWN_LATENCY_MS

    consecutive_failures = 0

    if profile is not None:

        if profile.success_ema is not None:

            success = profile.success_ema

        if profile.latency_ema_ms is not None:

            latency = profile.latency_ema_ms

        consecutive_failures = (
            profile.consecutive_failures
        )

    if (
        not math.isfinite(success)
        or not 0 <= success <= 1
    ):

        raise ValueError("Invalid success EMA")

    if (
        not math.isfinite(latency)
        or latency < 0
    ):

        raise ValueError("Invalid latency EMA")

    if (
        type(consecutive_failures) is not int
        or consecutive_failures < 0
    ):

        raise ValueError(
            "Invalid consecutive failure count"
        )

    latency_score = 1.0 / (
        1.0 + latency / REFERENCE_LATENCY_MS
    )

    failure_score = 1.0 / (
        1.0 + consecutive_failures
    )

    rating = (
        SUCCESS_WEIGHT * success

        + LATENCY_WEIGHT * latency_score

        + FAILURE_WEIGHT * failure_score
    )

    return min(
        1.0,
        max(0.0, rating),
    )


def describe_relay_rating(
    profile: RelayProfile,
) -> dict:
    """Return a profile with its calculated rating."""

    return {
        **profile.to_dict(),

        "rating": calculate_relay_rating(
            profile
        ),
    }