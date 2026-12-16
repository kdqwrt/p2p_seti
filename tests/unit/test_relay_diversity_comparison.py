"""Sprint 7: controlled subnet diversity evaluation."""

import json
import random
import statistics

from pathlib import Path

import pytest

from p2p.tunnel.relay_profiles import RelayProfileStore

from p2p.tunnel.relay_rating import calculate_relay_rating

from p2p.tunnel.relay_diversity import (
    describe_route_diversity,
)

from p2p.tunnel.route_selector import (
    RouteSelectionError,
)

from test_tunnel_route_selector import (
    contacts,
    make_selector,
)

from test_relay_diversity_selection import diverse_contacts


REPETITIONS = 30

BASE_SEED = 42

MODES = ("off", "prefer", "strict")

RESULT_DIR = Path(
    "experiments/results/sprint7/diversity_comparison"
)


def prepare_profiles(contacts):

    store = RelayProfileStore()

    for index, contact in enumerate(
        contacts[1:-1],
        start=1,
    ):

        latency = index * 20

        for _ in range(10):

            store.observe(
                contact,
                successful=True,
                latency_ms=latency,
            )

    return store


def measure_route(
    selected,
    profiles,
    adversarial_ids,
):

    relays = selected.relays

    adversarial_count = sum(
        contact.node_id in adversarial_ids

        for contact in relays
    )

    ratings = [
        calculate_relay_rating(
            profiles.get(contact.node_id)
        )

        for contact in relays
    ]

    diversity = describe_route_diversity(
        relays
    )

    return {
        "successful": True,

        "relay_ids": [
            contact.node_id.hex()
            for contact in relays
        ],

        "relay_hosts": [
            contact.host
            for contact in relays
        ],

        "adversarial_relay_count": (
            adversarial_count
        ),

        "adversarial_relay_share": (
            adversarial_count / len(relays)
        ),

        "fully_adversarial_route": (
            adversarial_count == len(relays)
        ),

        "mean_rating": statistics.mean(
            ratings
        ),

        "min_rating": min(ratings),

        **diversity,
    }


def summarize(values):

    if not values:

        return {"n": 0}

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
async def test_diversity_comparison(
    diverse_contacts,
):

    contacts = diverse_contacts

    adversarial_ids = {
        contact.node_id

        for contact in contacts[1:5]
    }

    rows = []

    for repetition in range(REPETITIONS):

        seed = BASE_SEED + repetition

        for mode in MODES:

            profiles = prepare_profiles(
                contacts
            )

            selector = make_selector(
                contacts,
                strategy="rated",
                relay_profiles=profiles,
                diversity_mode=mode,
            )

            selector._random = random.Random(
                seed
            )

            row = {
                "repetition": repetition + 1,
                "seed": seed,
                "mode": mode,
            }

            try:

                selected = await selector.select_route(
                    contacts[-1].node_id
                )

            except RouteSelectionError as exc:

                row.update({
                    "successful": False,
                    "error": str(exc),
                })

            else:

                row.update(
                    measure_route(
                        selected,
                        profiles,
                        adversarial_ids,
                    )
                )

            rows.append(row)

    summary = {}

    for mode in MODES:

        mode_rows = [
            row

            for row in rows

            if row["mode"] == mode
        ]

        successful_rows = [
            row

            for row in mode_rows

            if row["successful"]
        ]

        fully_adversarial = sum(
            row["fully_adversarial_route"]

            for row in successful_rows
        )

        result = {
            "attempts": len(mode_rows),

            "successful_routes": len(
                successful_rows
            ),

            "failed_routes": (
                len(mode_rows)
                - len(successful_rows)
            ),

            "route_success_rate": (
                len(successful_rows)
                / len(mode_rows)
            ),

            "fully_adversarial_routes": (
                fully_adversarial
            ),

            "fully_adversarial_route_rate": (
                fully_adversarial
                / len(successful_rows)

                if successful_rows
                else None
            ),
        }

        for metric in (
            "adversarial_relay_count",
            "adversarial_relay_share",
            "distinct_subnets",
            "max_subnet_share",
            "diversity_ratio",
            "mean_rating",
            "min_rating",
        ):

            result[metric] = summarize([
                row[metric]

                for row in successful_rows
            ])

        summary[mode] = result

    passed = (
        all(
            summary[mode]["successful_routes"]
            == REPETITIONS

            for mode in MODES
        )

        and summary["off"][
            "fully_adversarial_routes"
        ] == REPETITIONS

        and all(
            summary[mode][
                "fully_adversarial_routes"
            ] == 0

            for mode in ("prefer", "strict")
        )

        and all(
            summary[mode][
                "distinct_subnets"
            ]["min"] == 3

            for mode in ("prefer", "strict")
        )

        and all(
            summary[mode][
                "adversarial_relay_count"
            ]["max"] <= 1

            for mode in ("prefer", "strict")
        )
    )

    report = {
        "schema_version": 1,

        "experiment": (
            "relay_diversity_comparison"
        ),

        "environment": (
            "controlled_unit_test"
        ),

        "synthetic_profiles": True,

        "real_network_measurements": False,

        "attack_model": (
            "single_subnet_concentration"
        ),

        "changed_factor": (
            "relay_diversity_mode"
        ),

        "strategy": "rated",

        "candidate_count": len(
            contacts[1:-1]
        ),

        "adversarial_candidate_count": len(
            adversarial_ids
        ),

        "adversarial_candidate_ids": sorted(
            node_id.hex()

            for node_id in adversarial_ids
        ),

        "relay_count": 3,

        "repetitions_per_mode": REPETITIONS,

        "base_seed": BASE_SEED,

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
        "\nSPRINT7 RELAY DIVERSITY COMPARISON"
    )

    print(
        "Total selections:",
        len(rows),
    )

    print(
        "Adversarial candidates:",
        len(adversarial_ids),
    )

    for mode in MODES:

        item = summary[mode]

        print(f"\nMode: {mode}")

        print(
            "Successful routes:",
            item["successful_routes"],
        )

        print(
            "Fully adversarial routes:",
            item["fully_adversarial_routes"],
        )

        if not item["successful_routes"]:

            continue

        print(
            "Mean adversarial share:",
            f"{item['adversarial_relay_share']['mean']:.6f}",
        )

        print(
            "Mean distinct subnets:",
            f"{item['distinct_subnets']['mean']:.3f}",
        )

        print(
            "Mean maximum subnet share:",
            f"{item['max_subnet_share']['mean']:.6f}",
        )

        print(
            "Mean route rating:",
            f"{item['mean_rating']['mean']:.6f}",
        )

    print("\nResults:", output)

    print("Passed:", passed)

    assert passed