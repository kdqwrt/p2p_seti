import json
import random
import statistics

from pathlib import Path

import pytest

from p2p.tunnel.relay_profiles import RelayProfileStore

from p2p.tunnel.relay_rating import calculate_relay_rating

from test_tunnel_route_selector import (
    contacts,
    make_selector,
)


REPETITIONS = 30

BASE_SEED = 42

RESULT_DIR = Path(
    "experiments/results/sprint7/relay_comparison"
)


def prepare_profiles(contacts):

    store = RelayProfileStore()

    candidates = contacts[1:-1]

    for index, contact in enumerate(candidates):

        latency = 20 + index * 40

        for _ in range(10):

            store.observe(
                contact,
                successful=True,
                latency_ms=latency,
            )

        for _ in range(index % 4):

            store.observe(
                contact,
                successful=False,
            )

    return store


def measure_route(selected, profiles):

    ratings = []

    latencies = []

    success_values = []

    failures = []

    for contact in selected.relays:

        profile = profiles.get(
            contact.node_id
        )

        assert profile is not None

        ratings.append(
            calculate_relay_rating(profile)
        )

        latencies.append(
            profile.latency_ema_ms
        )

        success_values.append(
            profile.success_ema
        )

        failures.append(
            profile.consecutive_failures
        )

    return {
        "relay_ids": [
            contact.node_id.hex()
            for contact in selected.relays
        ],

        "mean_rating": statistics.mean(
            ratings
        ),

        "min_rating": min(ratings),

        "mean_latency_ema_ms": statistics.mean(
            latencies
        ),

        "mean_success_ema": statistics.mean(
            success_values
        ),

        "consecutive_failures_sum": sum(
            failures
        ),

        "relay_count": len(
            selected.relays
        ),
    }


def summarize(values):

    ordered = sorted(values)

    result = {
        "n": len(ordered),

        "min": min(ordered),

        "max": max(ordered),

        "mean": statistics.mean(ordered),

        "median": statistics.median(ordered),
    }

    if len(ordered) >= 20:

        result["p95"] = statistics.quantiles(
            ordered,
            n=100,
            method="inclusive",
        )[94]

    return result


@pytest.mark.asyncio
async def test_random_vs_rated_comparison(
    contacts,
):

    assert len(contacts[1:-1]) > 3

    rows = []

    for repetition in range(REPETITIONS):

        seed = BASE_SEED + repetition

        for strategy in ("random", "rated"):

            profiles = prepare_profiles(
                contacts
            )

            selector = make_selector(
                contacts,
                strategy=strategy,
                relay_profiles=profiles,
            )

            # Reproducible randomness for the experiment.
            # Production selection still uses SystemRandom.
            selector._random = random.Random(seed)

            selected = await selector.select_route(
                contacts[-1].node_id
            )

            metrics = measure_route(
                selected,
                profiles,
            )

            assert metrics["relay_count"] == 3

            rows.append({
                "repetition": repetition + 1,
                "seed": seed,
                "strategy": strategy,
                **metrics,
            })

    summary = {}

    for strategy in ("random", "rated"):

        selected_rows = [
            row

            for row in rows

            if row["strategy"] == strategy
        ]

        summary[strategy] = {}

        for metric in (
            "mean_rating",
            "min_rating",
            "mean_latency_ema_ms",
            "mean_success_ema",
            "consecutive_failures_sum",
        ):

            summary[strategy][metric] = summarize([
                row[metric]

                for row in selected_rows
            ])

    random_rating = (
        summary["random"]["mean_rating"]["mean"]
    )

    rated_rating = (
        summary["rated"]["mean_rating"]["mean"]
    )

    paired_checks = []

    for repetition in range(1, REPETITIONS + 1):

        pair = {
            row["strategy"]: row

            for row in rows

            if row["repetition"] == repetition
        }

        random_score = pair["random"]["mean_rating"]

        rated_score = pair["rated"]["mean_rating"]

        paired_checks.append(
            rated_score + 1e-12 >= random_score
        )

    passed = (
        all(paired_checks)

        and rated_rating > random_rating
    )

    report = {
        "schema_version": 1,

        "experiment": "relay_strategy_comparison",

        "environment": "controlled_unit_test",

        "synthetic_profiles": True,

        "real_network_measurements": False,

        "repetitions_per_strategy": REPETITIONS,

        "base_seed": BASE_SEED,

        "candidate_count": len(contacts[1:-1]),

        "changed_factor": "relay_selection_strategy",

        "strategies": ["random", "rated"],

        "random_mean_rating": random_rating,

        "rated_mean_rating": rated_rating,

        "rating_improvement_percent": (
            (rated_rating - random_rating)
            / random_rating
            * 100
        ),

        "rated_not_worse_count": sum(
            paired_checks
        ),

        "summary": summary,

        "measurements": rows,

        "passed": passed,
    }

    RESULT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    output = RESULT_DIR / "comparison.json"

    output.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    print(
        "\nSPRINT7 RELAY STRATEGY COMPARISON"
    )

    print(
        "Repetitions per strategy:",
        REPETITIONS,
    )

    print(
        "Total selections:",
        len(rows),
    )

    print(
        "Random mean rating:",
        f"{random_rating:.6f}",
    )

    print(
        "Rated mean rating:",
        f"{rated_rating:.6f}",
    )

    print(
        "Rating improvement percent:",
        f"{report['rating_improvement_percent']:.3f}",
    )

    print(
        "Rated not worse:",
        f"{sum(paired_checks)}/{REPETITIONS}",
    )

    print(
        "Random mean latency EMA:",
        f"{summary['random']['mean_latency_ema_ms']['mean']:.3f}",
    )

    print(
        "Rated mean latency EMA:",
        f"{summary['rated']['mean_latency_ema_ms']['mean']:.3f}",
    )

    print(
        "Random mean success EMA:",
        f"{summary['random']['mean_success_ema']['mean']:.6f}",
    )

    print(
        "Rated mean success EMA:",
        f"{summary['rated']['mean_success_ema']['mean']:.6f}",
    )

    print("Results:", output)

    print("Passed:", passed)

    assert passed