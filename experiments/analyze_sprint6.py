
from __future__ import annotations

import argparse
import csv
import json
import math
import statistics

from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

RESULTS_ROOT = (
    ROOT / "experiments" / "results" / "sprint6"
)

SUITES_ROOT = (
    ROOT / "experiments" / "results"
    / "sprint6_suites"
)

ANALYSIS_ROOT = (
    ROOT / "experiments" / "results"
    / "sprint6_analysis"
)

TOPOLOGIES = (
    "star",
    "ring",
    "tree",
    "multi-seed",
)

REPORT_FILES = {
    "multihop": "multihop_summary.json",
    "bootstrap_failure": "bootstrap_failure.json",
    "storage_failure": "storage_failure.json",
    "lookup_failure": "lookup_failure.json",
    "relay_failure": "relay_failure.json",
}


def read_json(path: Path) -> dict:

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def read_optional(path: Path) -> dict:

    if not path.is_file():
        return {}

    return read_json(path)


def write_json(path: Path, data: dict):

    path.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )


def write_csv(
    path: Path,
    rows: list[dict],
):

    if not rows:

        path.write_text(
            "",
            encoding="utf-8-sig",
        )

        return

    fields = list(
        dict.fromkeys(
            key
            for row in rows
            for key in row
        )
    )

    with path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fields,
        )

        writer.writeheader()

        writer.writerows(rows)


def calculate_statistics(
    values: list,
) -> dict:

    clean = sorted(
        float(value)

        for value in values

        if (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
        )
    )

    n = len(clean)

    if n == 0:

        return {
            "n": 0,
            "min": None,
            "max": None,
            "mean": None,
            "median": None,
            "p95": None,
        }

    # Метод ближайшего ранга.
    # p95 рассчитывается только при n >= 20.

    p95 = (
        clean[math.ceil(0.95 * n) - 1]

        if n >= 20

        else None
    )

    return {
        "n": n,

        "min": round(min(clean), 4),

        "max": round(max(clean), 4),

        "mean": round(
            statistics.mean(clean),
            4,
        ),

        "median": round(
            statistics.median(clean),
            4,
        ),

        "p95": (
            round(p95, 4)

            if p95 is not None

            else None
        ),
    }


def load_run(
    run_id: str,
    scenario: str,
    group: str,
    suite_case: dict | None = None,
    replaces_case: int | None = None,
) -> dict:

    run_dir = RESULTS_ROOT / run_id

    manifest = read_json(
        run_dir / "manifest.json"
    )

    convergence = read_optional(
        run_dir / "convergence.json"
    )

    routing = read_optional(
        run_dir / "routing_validation.json"
    )

    shutdown = read_optional(
        run_dir / "shutdown.json"
    )

    metadata = read_optional(
        run_dir / "suite_metadata.json"
    )

    report = read_optional(
        run_dir / REPORT_FILES[scenario]
    )

    parameters = manifest.get(
        "parameters", {}
    )

    experiment_passed = (
        report.get("passed") is True
    )

    converged = (
        convergence.get("converged")
        is True
    )

    routing_valid = (
        routing.get("valid") is True
    )

    all_stopped = (
        shutdown.get("all_stopped") is True
        and not shutdown.get("errors", [])
    )

    passed = (
        experiment_passed
        and converged
        and routing_valid
        and all_stopped
    )

    if suite_case is not None:

        # Исходные результаты не изменяем.

        passed = (
            passed
            and suite_case.get("passed") is True
        )

    raw_lookups = []

    if scenario == "multihop":

        lookup_data = read_optional(
            run_dir / "multihop_lookups.json"
        )

        raw_lookups = lookup_data.get(
            "results", []
        )

    return {
        "group": group,

        "run_id": run_id,

        "case_number": (
            suite_case.get("number")
            if suite_case else None
        ),

        "replaces_case": replaces_case,

        "source_sha256": (
            metadata.get("source_sha256")

            or (
                suite_case.get("source_sha256")
                if suite_case else None
            )
        ),

        "topology": manifest["topology"],

        "scenario": scenario,

        "node_count": manifest["node_count"],

        "transport": parameters.get(
            "transport_mode"
        ),

        "k": parameters.get("k"),

        "alpha": parameters.get("alpha"),

        "replication_factor": parameters.get(
            "replication_factor"
        ),

        "converged": converged,

        "convergence_ms": convergence.get(
            "cold_convergence_ms"
        ),

        "convergence_rounds": convergence.get(
            "rounds_completed"
        ),

        "routing_valid": routing_valid,

        "total_contacts": routing.get(
            "total_contacts"
        ),

        "max_bucket_size": routing.get(
            "max_bucket_size"
        ),

        "incomplete_ratio": routing.get(
            "incomplete_ratio"
        ),

        "experiment_passed": experiment_passed,

        "all_stopped": all_stopped,

        "passed": passed,

        "report_present": bool(report),

        "error": (
            suite_case.get("error")
            if suite_case else report.get("error")
        ),

        "report": report,

        "lookups": raw_lookups,
    }


def load_original_suite(
    suite_id: str,
) -> tuple[dict, list[dict]]:

    path = (
        SUITES_ROOT
        / suite_id
        / "summary.json"
    )

    summary = read_json(path)

    results = []

    for case in summary["results"]:

        run_id = case.get("run_id")

        if not run_id:

            raise RuntimeError(
                "Missing run_id for case "
                f"{case['number']}"
            )

        run = load_run(
            run_id=run_id,
            scenario=case["scenario"],
            group="original_suite",
            suite_case=case,
        )

        results.append(run)

    return summary, results


def confirmed_lookups(
    runs: list[dict],
) -> list[dict]:

    return [
        item["result"]

        for run in runs

        for item in run["lookups"]

        if (
            item.get("confirmed") is True

            and item.get(
                "target_absent_before"
            ) is True

            and item["result"].get(
                "found"
            ) is True

            and item["result"].get(
                "multihop_confirmed"
            ) is True

            and item["result"].get(
                "intermediate_count", 0
            ) >= 1
        )
    ]


def success_rate(
    successful: int,
    total: int,
) -> float | None:

    if not total:
        return None

    return round(
        successful / total * 100,
        4,
    )


def build_analysis(
    runs: list[dict],
) -> tuple[list, list, list]:

    topology_rows = []

    metric_rows = []

    failure_rows = []

    groups = sorted({
        run["group"]

        for run in runs
    })

    def add_metric(
        group,
        topology,
        scenario,
        metric,
        unit,
        values,
    ):

        metric_rows.append({
            "group": group,

            "topology": topology,

            "scenario": scenario,

            "metric": metric,

            "unit": unit,

            **calculate_statistics(values),
        })

    for group in groups:

        grouped_runs = [
            run

            for run in runs

            if run["group"] == group
        ]

        for topology in TOPOLOGIES:

            selected = [
                run

                for run in grouped_runs

                if (
                    run["topology"] == topology
                    and run["scenario"] == "multihop"
                )
            ]

            if not selected:
                continue

            passed_runs = [
                run

                for run in selected

                if run["passed"]
            ]

            lookups = confirmed_lookups(
                selected
            )

            attempts = sum(
                len(run["lookups"])

                for run in selected
            )

            convergence_values = [
                run["convergence_ms"]

                for run in selected

                if run["converged"]
            ]

            lookup_values = [
                item.get("duration_ms")

                for item in lookups
            ]

            rpc_values = [
                item.get("rpc_count")

                for item in lookups
            ]

            iteration_values = [
                item.get("iterations")

                for item in lookups
            ]

            contacts_values = [
                run["total_contacts"]

                for run in selected

                if run["routing_valid"]
            ]

            incomplete_values = [
                run["incomplete_ratio"] * 100

                for run in selected

                if (
                    run["routing_valid"]

                    and run["incomplete_ratio"]
                    is not None
                )
            ]

            convergence_stats = (
                calculate_statistics(
                    convergence_values
                )
            )

            lookup_stats = (
                calculate_statistics(
                    lookup_values
                )
            )

            topology_rows.append({
                "group": group,

                "topology": topology,

                "runs": len(selected),

                "passed_runs": len(passed_runs),

                "failed_runs": (
                    len(selected)
                    - len(passed_runs)
                ),

                "run_success_rate_pct": (
                    success_rate(
                        len(passed_runs),
                        len(selected),
                    )
                ),

                "converged_runs": sum(
                    run["converged"]

                    for run in selected
                ),

                "routing_valid_runs": sum(
                    run["routing_valid"]

                    for run in selected
                ),

                "convergence_mean_ms": (
                    convergence_stats["mean"]
                ),

                "convergence_median_ms": (
                    convergence_stats["median"]
                ),

                "lookup_attempts": attempts,

                "successful_lookups": (
                    len(lookups)
                ),

                "failed_lookups": (
                    attempts - len(lookups)
                ),

                "lookup_success_rate_pct": (
                    success_rate(
                        len(lookups),
                        attempts,
                    )
                ),

                "lookup_mean_ms": (
                    lookup_stats["mean"]
                ),

                "lookup_median_ms": (
                    lookup_stats["median"]
                ),

                "lookup_p95_ms": (
                    lookup_stats["p95"]
                ),

                "mean_rpc": (
                    calculate_statistics(
                        rpc_values
                    )["mean"]
                ),

                "mean_iterations": (
                    calculate_statistics(
                        iteration_values
                    )["mean"]
                ),

                "mean_routing_contacts": (
                    calculate_statistics(
                        contacts_values
                    )["mean"]
                ),

                "mean_incomplete_pct": (
                    calculate_statistics(
                        incomplete_values
                    )["mean"]
                ),
            })

            metrics = (
                (
                    "cold_convergence",
                    "ms",
                    convergence_values,
                ),

                (
                    "lookup_duration",
                    "ms",
                    lookup_values,
                ),

                (
                    "rpc_count",
                    "count",
                    rpc_values,
                ),

                (
                    "iterations",
                    "count",
                    iteration_values,
                ),

                (
                    "routing_contacts",
                    "count",
                    contacts_values,
                ),

                (
                    "incomplete_routing",
                    "percent",
                    incomplete_values,
                ),

                (
                    "lookup_timeouts",
                    "count",
                    [
                        item.get("timeouts")

                        for item in lookups
                    ],
                ),
            )

            for metric, unit, values in metrics:

                add_metric(
                    group,
                    topology,
                    "multihop",
                    metric,
                    unit,
                    values,
                )

        # Отказные эксперименты.

        for topology in TOPOLOGIES:

            for scenario in (
                "bootstrap_failure",
                "storage_failure",
                "lookup_failure",
                "relay_failure",
            ):

                selected = [
                    run

                    for run in grouped_runs

                    if (
                        run["topology"] == topology

                        and run["scenario"]
                        == scenario
                    )
                ]

                if not selected:
                    continue

                reports = [
                    run["report"]

                    for run in selected
                ]

                passed_count = sum(
                    run["passed"]

                    for run in selected
                )

                row = {
                    "group": group,

                    "topology": topology,

                    "scenario": scenario,

                    "runs": len(selected),

                    "passed": passed_count,

                    "failed": (
                        len(selected)
                        - passed_count
                    ),

                    "success_rate_pct": (
                        success_rate(
                            passed_count,
                            len(selected),
                        )
                    ),
                }

                if scenario == "bootstrap_failure":

                    row["find_node_successful"] = sum(
                        report.get(
                            "find_node_passed"
                        ) is True

                        for report in reports
                    )

                    row["find_value_successful"] = sum(
                        report.get(
                            "find_value_passed"
                        ) is True

                        for report in reports
                    )

                elif scenario == "storage_failure":

                    row["available_after_failure"] = sum(
                        report.get(
                            "availability_passed"
                        ) is True

                        for report in reports
                    )

                    row["replication_restored"] = sum(
                        report.get(
                            "replication_restored"
                        ) is True

                        for report in reports
                    )

                    values = [
                        report.get(
                            "replica_recovery", {}
                        ).get("recovery_ms")

                        for report in reports

                        if report.get(
                            "replication_restored"
                        ) is True
                    ]

                    add_metric(
                        group,
                        topology,
                        scenario,
                        "replica_recovery",
                        "ms",
                        values,
                    )

                    row["mean_recovery_ms"] = (
                        calculate_statistics(
                            values
                        )["mean"]
                    )

                    add_metric(
                        group,
                        topology,
                        scenario,
                        "fault_to_lookup_result",
                        "ms",
                        [
                            report.get(
                                "fault_to_lookup_result_ms"
                            )

                            for report in reports

                            if report.get(
                                "find_value_passed"
                            ) is True
                        ],
                    )

                elif scenario == "lookup_failure":

                    row["target_found"] = sum(
                        report.get(
                            "target_found"
                        ) is True

                        for report in reports
                    )

                    row["candidate_failure_observed"] = sum(
                        report.get(
                            "victim_failure_observed"
                        ) is True

                        for report in reports
                    )

                    add_metric(
                        group,
                        topology,
                        scenario,
                        "fault_to_result",
                        "ms",
                        [
                            report.get(
                                "fault_to_result_ms"
                            )

                            for report in reports

                            if report.get(
                                "passed"
                            ) is True
                        ],
                    )

                elif scenario == "relay_failure":

                    row["pool_restored"] = sum(
                        report.get(
                            "pool_restored"
                        ) is True

                        for report in reports
                    )

                    row["delivery_before_successful"] = sum(
                        report.get(
                            "message_before_passed"
                        ) is True

                        for report in reports
                    )

                    row["delivery_after_successful"] = sum(
                        report.get(
                            "message_after_passed"
                        ) is True

                        for report in reports
                    )

                    for metric, field in (
                        (
                            "pool_recovery",
                            "pool_recovery_ms",
                        ),

                        (
                            "fault_to_delivery",
                            "fault_to_delivery_ms",
                        ),
                    ):

                        add_metric(
                            group,
                            topology,
                            scenario,
                            metric,
                            "ms",
                            [
                                report.get(field)

                                for report in reports

                                if report.get(
                                    "passed"
                                ) is True
                            ],
                        )

                failure_rows.append(row)

    return (
        topology_rows,
        metric_rows,
        failure_rows,
    )


def main() -> int:

    parser = argparse.ArgumentParser(
        description="Analyze Sprint 6 results"
    )

    parser.add_argument(
        "--suite-id",
        required=True,
    )

    parser.add_argument(
        "--recheck",
        action="append",
        default=[],
        metavar="CASE:SCENARIO:RUN_ID",
    )

    args = parser.parse_args()

    original_summary, runs = (
        load_original_suite(
            args.suite_id
        )
    )

    original_cases = {
        case["number"]: case

        for case in original_summary["results"]
    }

    used_run_ids = {
        run["run_id"]

        for run in runs
    }

    for specification in args.recheck:

        case_number, scenario, run_id = (
            specification.split(":", 2)
        )

        case_number = int(case_number)

        original_case = original_cases[
            case_number
        ]

        if original_case["scenario"] != scenario:

            raise ValueError(
                "Recheck scenario mismatch"
            )

        if run_id in used_run_ids:

            raise ValueError(
                "Duplicate run ID"
            )

        run = load_run(
            run_id=run_id,
            scenario=scenario,
            group="corrected_rechecks",
            replaces_case=case_number,
        )

        if (
            run["topology"]
            != original_case["topology"]
        ):

            raise ValueError(
                "Recheck topology mismatch"
            )

        runs.append(run)

        used_run_ids.add(run_id)

    topology_rows, metrics, failures = (
        build_analysis(runs)
    )

    experiment_rows = [
        {
            key: value

            for key, value in run.items()

            if key not in (
                "report",
                "lookups",
            )
        }

        for run in runs
    ]

    timestamp = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    output_dir = (
        ANALYSIS_ROOT / timestamp
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=False,
    )

    write_csv(
        output_dir / "topology_comparison.csv",
        topology_rows,
    )

    write_csv(
        output_dir / "metrics_statistics.csv",
        metrics,
    )

    write_csv(
        output_dir / "failure_comparison.csv",
        failures,
    )

    write_csv(
        output_dir / "experiment_results.csv",
        experiment_rows,
    )

    rechecks = [
        run

        for run in runs

        if run["group"] == "corrected_rechecks"
    ]

    analysis = {
        "schema_version": 1,

        "original_suite_id": args.suite_id,

        "original_source_sha256": (
            original_summary.get("source_sha256")
        ),

        "original_suite": {
            "planned": original_summary["planned"],
            "completed": original_summary["completed"],
            "successful": original_summary["successful"],
            "failed": original_summary["failed"],
            "passed": original_summary["passed"],
        },

        "corrected_rechecks": {
            "total": len(rechecks),

            "successful": sum(
                run["passed"]

                for run in rechecks
            ),

            "failed": sum(
                not run["passed"]

                for run in rechecks
            ),

            "source_version_note": (
                "Manual rechecks have no verified "
                "source hash unless saved in metadata."
            ),
        },

        "statistics_policy": {
            "p95_method": "nearest_rank",

            "p95_minimum_sample_size": 20,

            "lookup_latency_sample": (
                "confirmed multihop lookups"
            ),

            "convergence_sample": (
                "successfully converged runs"
            ),

            "failed_runs_preserved": True,

            "versions_aggregated_together": False,
        },

        "topology_comparison": topology_rows,

        "metrics": metrics,

        "failure_comparison": failures,

        "experiments": experiment_rows,
    }

    write_json(
        output_dir / "analysis.json",
        analysis,
    )

    print("=" * 60)
    print("SPRINT 6 ANALYSIS")
    print("=" * 60)

    print(
        "Original suite: "
        f"{original_summary['successful']}/"
        f"{original_summary['completed']}"
    )

    print(
        "Corrected rechecks: "
        f"{sum(run['passed'] for run in rechecks)}"
        f"/{len(rechecks)}"
    )

    print()
    print("TOPOLOGY COMPARISON")

    for row in topology_rows:

        print(
            f"{row['group']} | "
            f"{row['topology']} | "
            f"runs={row['passed_runs']}/{row['runs']} | "
            f"lookups={row['successful_lookups']} | "
            f"convergence={row['convergence_mean_ms']} ms | "
            f"lookup={row['lookup_mean_ms']} ms | "
            f"RPC={row['mean_rpc']}"
        )

    print()
    print("FAILURE SCENARIOS")

    for row in failures:

        print(
            f"{row['group']} | "
            f"{row['topology']} | "
            f"{row['scenario']} | "
            f"passed={row['passed']}/{row['runs']}"
        )

    print()
    print(f"Results: {output_dir}")

    return 0


if __name__ == "__main__":

    raise SystemExit(main())
