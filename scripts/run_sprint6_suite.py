
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import time

from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

EXPERIMENT_SCRIPT = (
    ROOT / "scripts" / "demo_21_nodes_v2.py"
)

RESULTS_ROOT = (
    ROOT / "experiments" / "results" / "sprint6"
)

SUITES_ROOT = (
    ROOT / "experiments" / "results" / "sprint6_suites"
)

TOPOLOGIES = (
    "star",
    "ring",
    "tree",
    "multi-seed",
)

COLD_START_REPEATS = 5

STORAGE_FAILURE_REPEATS = 5

RELAY_FAILURE_REPEATS = 5


def write_json(path: Path, data: dict) -> None:

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    path.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )


def read_json(path: Path) -> dict:

    return json.loads(
        path.read_text(
            encoding="utf-8"
        )
    )


def utc_now() -> str:

    return datetime.now(
        timezone.utc
    ).isoformat()


def source_version() -> str:
    """Вычисляет отпечаток исходного кода."""

    files = [
        *ROOT.joinpath("src").rglob("*.py"),
        *ROOT.joinpath("scripts").rglob("*.py"),
        *ROOT.joinpath("experiments").glob("*.py"),
    ]

    for name in (
        "main.py",
        "pyproject.toml",
        "requirements.txt",
    ):

        path = ROOT / name

        if path.is_file():
            files.append(path)

    digest = hashlib.sha256()

    for path in sorted(set(files)):

        relative = path.relative_to(
            ROOT
        ).as_posix()

        digest.update(
            relative.encode("utf-8")
        )

        digest.update(b"\x00")

        digest.update(
            hashlib.sha256(
                path.read_bytes()
            ).digest()
        )

    return digest.hexdigest()


def build_plan() -> list[dict]:

    plan = []

    def add(
        topology: str,
        scenario: str,
        flag: str,
        repeat: int,
        result_file: str,
    ):

        plan.append({
            "number": len(plan) + 1,
            "topology": topology,
            "scenario": scenario,
            "flag": flag,
            "repeat": repeat,
            "result_file": result_file,
        })

    # Сравниваем bootstrap-топологии.
    # Чередование уменьшает влияние
    # изменения нагрузки компьютера.

    for repeat in range(
        1,
        COLD_START_REPEATS + 1,
    ):

        for topology in TOPOLOGIES:

            add(
                topology,
                "multihop",
                "--multihop",
                repeat,
                "multihop_summary.json",
            )

    # Работа без bootstrap.

    for topology in TOPOLOGIES:

        add(
            topology,
            "bootstrap_failure",
            "--bootstrap-failure",
            1,
            "bootstrap_failure.json",
        )

    # Отказы хранителя.

    for repeat in range(
        1,
        STORAGE_FAILURE_REPEATS + 1,
    ):

        add(
            "star",
            "storage_failure",
            "--storage-failure",
            repeat,
            "storage_failure.json",
        )

    # Отказ кандидата во время lookup.

    add(
        "star",
        "lookup_failure",
        "--lookup-failure",
        1,
        "lookup_failure.json",
    )

    # Отказы активного ретранслятора.

    for repeat in range(
        1,
        RELAY_FAILURE_REPEATS + 1,
    ):

        add(
            "star",
            "relay_failure",
            "--relay-failure",
            repeat,
            "relay_failure.json",
        )

    return plan


def existing_runs() -> set[Path]:

    if not RESULTS_ROOT.exists():
        return set()

    return {
        path.resolve()

        for path in RESULTS_ROOT.iterdir()

        if path.is_dir()
    }


def run_experiment(
    case: dict,
    suite_dir: Path,
    version: str,
) -> dict:

    before = existing_runs()

    started_ns = time.monotonic_ns()

    result = {
        **case,
        "started_utc": utc_now(),
        "source_sha256": version,
        "passed": False,
    }

    command = [
        sys.executable,
        "-u",
        str(EXPERIMENT_SCRIPT),
        "--topology",
        case["topology"],
        "--duration",
        "0",
        case["flag"],
    ]

    result["command"] = command

    filename = (
        f"{case['number']:03d}_"
        f"{case['topology']}_"
        f"{case['scenario']}.log"
    )

    log_path = suite_dir / "logs" / filename

    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    result["console_log"] = str(log_path)

    try:

        if source_version() != version:
            raise RuntimeError(
                "Source code changed during suite"
            )

        with log_path.open(
            "wb"
        ) as log_file:

            process = subprocess.run(
                command,
                cwd=ROOT,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                check=False,
            )

        result["returncode"] = (
            process.returncode
        )

        new_runs = (
            existing_runs() - before
        )

        if len(new_runs) != 1:

            raise RuntimeError(
                "Expected exactly one new run "
                f"directory, got {len(new_runs)}"
            )

        run_dir = next(iter(new_runs))

        result["run_id"] = run_dir.name

        result["run_dir"] = str(run_dir)

        manifest = read_json(
            run_dir / "manifest.json"
        )

        result["parameters"] = (
            manifest.get("parameters", {})
        )

        write_json(
            run_dir / "suite_metadata.json",
            {
                "suite_id": suite_dir.name,
                "case": case,
                "source_sha256": version,
                "started_utc": (
                    result["started_utc"]
                ),
                "timebase": "monotonic_ns",
                "netem": {
                    "enabled": False,
                },
                "convergence_random_seed": 42,
                "multihop_random_seed": 43,
                "bootstrap_random_seed": 44,
                "lookup_failure_random_seed": 45,
            },
        )

        shutdown_path = (
            run_dir / "shutdown.json"
        )

        if shutdown_path.exists():

            shutdown = read_json(
                shutdown_path
            )

            result["all_stopped"] = (
                shutdown.get("all_stopped")
                is True
            )

        else:

            result["all_stopped"] = False

        report_path = (
            run_dir / case["result_file"]
        )

        if not report_path.exists():

            raise RuntimeError(
                "Experiment report is missing"
            )

        report = read_json(
            report_path
        )

        result["experiment_passed"] = (
            report.get("passed") is True
        )

        result["passed"] = (
            process.returncode == 0
            and result["experiment_passed"]
            and result["all_stopped"]
            and manifest.get("topology")
            == case["topology"]
        )

        convergence_path = (
            run_dir / "convergence.json"
        )

        if convergence_path.exists():

            convergence = read_json(
                convergence_path
            )

            result["converged"] = (
                convergence.get("converged")
            )

            result["convergence_ms"] = (
                convergence.get(
                    "cold_convergence_ms"
                )
            )

        routing_path = (
            run_dir / "routing_validation.json"
        )

        if routing_path.exists():

            routing = read_json(
                routing_path
            )

            result["routing_valid"] = (
                routing.get("valid")
            )

            result["incomplete_ratio"] = (
                routing.get("incomplete_ratio")
            )

        result["passed"] = (
            result["passed"]

            and result.get("converged") is True

            and result.get("routing_valid") is True
        )

    except Exception as exc:

        result["passed"] = False

        result["error_type"] = (
            type(exc).__name__
        )

        result["error"] = str(exc)

    finally:

        result["finished_utc"] = utc_now()

        result["duration_ms"] = (
            time.monotonic_ns() - started_ns
        ) / 1_000_000

    return result


def main() -> int:

    suite_id = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    suite_dir = (
        SUITES_ROOT / suite_id
    )

    suite_dir.mkdir(
        parents=True,
        exist_ok=False,
    )

    plan = build_plan()

    version = source_version()

    summary = {
        "suite_id": suite_id,
        "source_sha256": version,
        "started_utc": utc_now(),
        "planned": len(plan),
        "completed": 0,
        "successful": 0,
        "failed": 0,
        "passed": False,
        "results": [],
    }

    write_json(
        suite_dir / "plan.json",
        {
            "suite_id": suite_id,
            "cases": plan,
        },
    )

    write_json(
        suite_dir / "summary.json",
        summary,
    )

    print("=" * 60)
    print("SPRINT 6 EXPERIMENT SUITE")
    print("=" * 60)

    print(
        f"Planned experiments: {len(plan)}"
    )

    print(
        f"Suite directory: {suite_dir}"
    )

    suite_started_ns = (
        time.monotonic_ns()
    )

    try:

        for case in plan:

            print()

            print(
                f"[{case['number']}/{len(plan)}] "
                f"{case['topology']} / "
                f"{case['scenario']} / "
                f"repeat={case['repeat']}",
                flush=True,
            )

            result = run_experiment(
                case,
                suite_dir,
                version,
            )

            summary["results"].append(
                result
            )

            summary["completed"] = len(
                summary["results"]
            )

            summary["successful"] = sum(
                item["passed"]

                for item in summary["results"]
            )

            summary["failed"] = (
                summary["completed"]
                - summary["successful"]
            )

            write_json(
                suite_dir / "summary.json",
                summary,
            )

            print(
                f"Result: {result['passed']}",
                flush=True,
            )

            # Не запускаем следующую сеть,
            # если предыдущая не остановлена.

            if not result.get("all_stopped"):

                summary["abort_reason"] = (
                    "Clean shutdown not confirmed"
                )

                print(
                    "Suite aborted: "
                    "clean shutdown not confirmed"
                )

                break

            if source_version() != version:

                summary["abort_reason"] = (
                    "Source code changed"
                )

                break

    except KeyboardInterrupt:

        summary["abort_reason"] = (
            "Interrupted by operator"
        )

    finally:

        summary["finished_utc"] = utc_now()

        summary["duration_ms"] = (
            time.monotonic_ns()
            - suite_started_ns
        ) / 1_000_000

        summary["passed"] = (
            summary["completed"]
            == summary["planned"]

            and summary["failed"] == 0

            and not summary.get(
                "abort_reason"
            )
        )

        write_json(
            suite_dir / "summary.json",
            summary,
        )

    print()
    print("=" * 60)
    print("SPRINT 6 SUITE RESULT")
    print("=" * 60)

    print(f"Planned: {summary['planned']}")

    print(f"Completed: {summary['completed']}")

    print(f"Successful: {summary['successful']}")

    print(f"Failed: {summary['failed']}")

    print(f"Passed: {summary['passed']}")

    print(
        f"Results: {suite_dir / 'summary.json'}"
    )

    return 0 if summary["passed"] else 1


if __name__ == "__main__":

    raise SystemExit(main())
