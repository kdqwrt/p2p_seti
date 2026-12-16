"""Sprint 7: sequential Docker testbed startup."""

from __future__ import annotations

import json
import subprocess
import time

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

TESTBED = ROOT / "docker" / "sprint7"

COMPOSE = TESTBED / "compose.json"

MANIFEST = TESTBED / "manifest.json"

RESULT_DIR = (
    ROOT
    / "experiments"
    / "results"
    / "sprint7"
    / "docker"
)

STARTUP_TIMEOUT = 180.0

POLL_INTERVAL = 2.0


def docker(
    *args: str,
    check: bool = True,
) -> subprocess.CompletedProcess:

    return subprocess.run(
        ["docker", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=check,
    )


def container_name(node: dict) -> str:

    return f"p2p-sprint7-{node['name']}"


def is_running(name: str) -> bool:

    result = docker(
        "inspect",
        "--format",
        "{{.State.Running}}",
        name,
        check=False,
    )

    return (
        result.returncode == 0
        and result.stdout.strip() == "true"
    )


def get_logs(name: str) -> str:

    result = docker(
        "logs",
        name,
        check=False,
    )

    return result.stdout + "\n" + result.stderr

def get_application_logs(name: str) -> str:

    result = docker(
        "exec",
        name,
        "cat",
        "/runtime/node.log",
        check=False,
    )

    if result.returncode != 0:
        return ""

    return result.stdout

def check_listener(
    name: str,
    host: str,
    port: int,
) -> bool:

    result = docker(
        "exec",
        name,
        "ss",
        "-H",
        "-lnt",
        check=False,
    )

    if result.returncode != 0:
        return False

    endpoint = f"{host}:{port}"

    return any(
        len(line.split()) >= 4
        and line.split()[3] == endpoint

        for line in result.stdout.splitlines()
    )


def wait_ready(node: dict) -> dict:

    name = container_name(node)

    started = time.monotonic()

    deadline = started + STARTUP_TIMEOUT

    previous_checks = None

    checks = {}

    while time.monotonic() < deadline:

        if not is_running(name):

            raise RuntimeError(
                f"{name} stopped unexpectedly"
            )

        console_logs = get_logs(name)

        application_logs = get_application_logs(
            name
        )

        endpoint = (
            f"{node['ip']}:{node['port']}"
        )

        if "event=bootstrap_failed" in application_logs:

            raise RuntimeError(
                f"{name}: bootstrap failed"
            )

        listener_ready = check_listener(
            name,
            node["ip"],
            node["port"],
        )

        identity_ready = (
            f"NodeID: {node['node_id']}"
            in console_logs
        )

        transport_ready = (
            "Transport: ake"
            in console_logs
        )

        startup_ready = (
            "Interactive node console"
            in console_logs
        )

        address_ready = (
            f"Address: {endpoint}"
            in console_logs
        )

        if node["index"] == 1:

            bootstrap_ready = (
                "No bootstrap peers configured"
                in application_logs
            )

        else:

            bootstrap_ready = (
                "event=bootstrap_lookup_completed"
                in application_logs
            )

        checks = {
            "listener": listener_ready,
            "identity": identity_ready,
            "transport": transport_ready,
            "console": startup_ready,
            "address": address_ready,
            "bootstrap": bootstrap_ready,
        }

        if checks != previous_checks:

            print(
                f"{node['name']}: "
                + " | ".join(
                    f"{key}={'OK' if value else 'WAIT'}"

                    for key, value in checks.items()
                ),
                flush=True,
            )

            previous_checks = checks.copy()

        if all(checks.values()):

            return {
                "name": node["name"],
                "container": name,
                "ip": node["ip"],
                "port": node["port"],
                "node_id": node["node_id"],
                "listener_ready": True,
                "identity_verified": True,
                "transport_mode": "ake",
                "console_ready": True,
                "address_verified": True,
                "bootstrap_ready": True,
                "wait_duration_ms": (
                    time.monotonic() - started
                ) * 1000,
                "successful": True,
            }

        time.sleep(POLL_INTERVAL)

    missing = [
        key

        for key, value in checks.items()

        if not value
    ]

    raise TimeoutError(
        f"{name}: startup timeout; "
        f"missing checks: {', '.join(missing)}"
    )


def start_node(node: dict) -> dict:

    name = container_name(node)

    print(
        f"Starting {node['name']} "
        f"({node['ip']}:{node['port']})...",
        flush=True,
    )

    started = time.monotonic()

    try:
        # Stop the previous container before clearing
        # the persistent application log.
        docker(
            "compose",
            "-f",
            str(COMPOSE),
            "stop",
            node["name"],
        )

        # Remove only the previous application log.
        # Identity and state files remain untouched.
        docker(
            "run",
            "--rm",
            "--network",
            "none",
            "--mount",
            (
                f"type=volume,"
                f"source={node['volume']},"
                f"target=/runtime"
            ),
            "--entrypoint",
            "sh",
            "p2p-seti:sprint7",
            "-c",
            "rm -f /runtime/node.log",
        )

        docker(
            "compose",
            "-f",
            str(COMPOSE),
            "up",
            "-d",
            "--no-deps",
            "--force-recreate",
            node["name"],
        )

        result = wait_ready(node)

        result["startup_duration_ms"] = (
            time.monotonic() - started
        ) * 1000

        print(
            f"{node['name']}: READY "
            f"({result['startup_duration_ms']:.2f} ms)",
            flush=True,
        )

        return result

    finally:

        logs = get_logs(name)



        logs_dir = RESULT_DIR / "startup_logs"

        logs_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        (logs_dir / f"{node['name']}.log").write_text(
            logs,
            encoding="utf-8",
        )

        application_logs = get_application_logs(
            name
        )

        (
            logs_dir
            / f"{node['name']}_application.log"

        ).write_text(
            application_logs,
            encoding="utf-8",
        )


def main() -> None:

    manifest = json.loads(
        MANIFEST.read_text(
            encoding="utf-8-sig"
        )
    )

    nodes = sorted(
        manifest["nodes"],
        key=lambda node: node["index"],
    )

    assert len(nodes) == 21

    assert len({
        node["node_id"]
        for node in nodes
    }) == 21

    RESULT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    results = []

    errors = []

    started_at_ns = time.time_ns()

    started = time.monotonic()

    for node in nodes:

        try:

            results.append(
                start_node(node)
            )

        except (
            RuntimeError,
            TimeoutError,
            subprocess.SubprocessError,
        ) as exc:

            errors.append({
                "name": node["name"],
                "error": str(exc),
            })

            print(
                f"{node['name']}: FAILED: {exc}",
                flush=True,
            )

            # Stop the chain if a predecessor
            # has failed to start.
            break

    duration_ms = (
        time.monotonic() - started
    ) * 1000

    successful = (
        len(results) == len(nodes)
        and not errors
    )

    report = {
        "schema_version": 1,
        "experiment": "docker_testbed_startup",
        "started_at_ns": started_at_ns,
        "planned_nodes": len(nodes),
        "successful_nodes": len(results),
        "failed_nodes": len(errors),
        "total_duration_ms": duration_ms,
        "transport_mode": "ake",
        "bootstrap_topology": "chain",
        "image_id": manifest["image_id"],
        "relay_selection_strategy": manifest[
            "relay_selection_strategy"
        ],
        "relay_diversity_mode": manifest[
            "relay_diversity_mode"
        ],
        "nodes": results,
        "errors": errors,
        "passed": successful,
    }

    output = RESULT_DIR / "startup_report.json"

    output.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    print("\nSPRINT7 DOCKER STARTUP")

    print("Planned nodes:", len(nodes))

    print("Successful nodes:", len(results))

    print("Failed nodes:", len(errors))

    print(
        "Total duration ms:",
        f"{duration_ms:.2f}",
    )

    print("Results:", output)

    print("Passed:", successful)

    if not successful:

        raise SystemExit(1)


if __name__ == "__main__":

    main()