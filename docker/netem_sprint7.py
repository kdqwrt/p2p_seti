"""Sprint 7: controlled network degradation."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import math

from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

CONFIG_DIR = ROOT / "docker" / "sprint7" / "netem"

RESULTS_DIR = (
    ROOT / "experiments" / "results"
    / "sprint7" / "docker" / "netem"
)

MANIFEST_PATH = (
    ROOT / "docker" / "sprint7" / "manifest.json"
)

PROJECT = "p2p-sprint7"

INTERFACE = "eth0"

HANDLE = "7:"


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def run_command(args):

    result = subprocess.run(
        args,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
        check=False,
    )

    if result.returncode != 0:

        raise RuntimeError(
            f"Command failed: {' '.join(args)}\n"
            f"Exit code: {result.returncode}\n"
            f"{result.stderr.strip()}"
        )

    return result.stdout.strip()


def docker_exec(container, *args):

    return run_command([
        "docker",
        "exec",
        container,
        *args,
    ])


def load_manifest():

    manifest = json.loads(
        MANIFEST_PATH.read_text(
            encoding="utf-8-sig"
        )
    )

    nodes = {
        node["index"]: node
        for node in manifest["nodes"]
    }

    if set(nodes) != set(range(1, 22)):

        raise ValueError(
            "Expected 21 manifest nodes"
        )

    return nodes


def load_config(name):

    if not re.fullmatch(
        r"[a-zA-Z0-9_-]+",
        name,
    ):
        raise ValueError(
            "Invalid configuration name"
        )

    path = CONFIG_DIR / f"{name}.json"

    config = json.loads(
        path.read_text(
            encoding="utf-8-sig"
        )
    )

    required = {
        "schema_version",
        "name",
        "node_indexes",
        "delay_ms",
        "loss_percent",
        "seed",
        "queue_limit",
    }

    if (
        not isinstance(config, dict)
        or set(config) != required
    ):
        raise ValueError(
            "Invalid netem configuration"
        )

    if config["schema_version"] != 1:

        raise ValueError(
            "Unsupported schema"
        )

    if config["name"] != name:

        raise ValueError(
            "Configuration name mismatch"
        )

    indexes = config["node_indexes"]

    if (
        not isinstance(indexes, list)
        or not indexes
        or any(
            type(index) is not int
            or not 1 <= index <= 21
            for index in indexes
        )
        or len(set(indexes)) != len(indexes)
    ):
        raise ValueError(
            "Invalid node indexes"
        )

    delay = config["delay_ms"]

    if (
        type(delay) is not int
        or not 0 <= delay <= 1000
    ):
        raise ValueError(
            "Invalid delay_ms"
        )

    loss = config["loss_percent"]

    if (
        type(loss) not in (int, float)
        or not math.isfinite(loss)
        or not 0 <= loss <= 100
    ):
        raise ValueError(
            "Invalid loss_percent"
        )

    seed = config["seed"]

    if (
        type(seed) is not int
        or not 1 <= seed < 2**64
    ):
        raise ValueError(
            "Invalid seed"
        )

    limit = config["queue_limit"]

    if (
        type(limit) is not int
        or not 1 <= limit <= 100000
    ):
        raise ValueError(
            "Invalid queue_limit"
        )

    # Only one degradation factor may vary.

    if delay > 0 and loss > 0:

        raise ValueError(
            "Delay and loss must be tested separately"
        )

    return config


def resolve_containers(config):

    nodes = load_manifest()

    containers = []

    for index in config["node_indexes"]:

        node = nodes[index]

        expected_name = f"node{index:02d}"

        if node["name"] != expected_name:

            raise ValueError(
                "Manifest node name mismatch"
            )

        container = (
            f"{PROJECT}-{expected_name}"
        )

        info = json.loads(
            run_command([
                "docker",
                "inspect",
                container,
            ])
        )[0]

        if not info["State"]["Running"]:

            raise RuntimeError(
                f"Container is not running: {container}"
            )

        labels = (
            info["Config"].get("Labels") or {}
        )

        if labels.get(
            "com.docker.compose.project"
        ) != PROJECT:

            raise RuntimeError(
                f"Unexpected Docker project: {container}"
            )

        docker_exec(
            container,
            "ip",
            "link",
            "show",
            "dev",
            INTERFACE,
        )

        containers.append(container)

    return containers


def read_qdisc(container):

    return docker_exec(
        container,
        "tc",
        "-s",
        "qdisc",
        "show",
        "dev",
        INTERFACE,
    )


def parse_qdisc(raw):

    lines = [
        line.strip()
        for line in raw.splitlines()
        if line.startswith("qdisc ")
    ]

    roots = [
        line
        for line in lines
        if " root " in line
    ]

    if len(roots) != 1:

        raise RuntimeError(
            "Unexpected root qdisc configuration"
        )

    root = roots[0]

    fields = root.split()

    result = {
        "kind": fields[1],
        "handle": fields[2],
        "delay_ms": 0.0,
        "loss_percent": 0.0,
        "seed": None,
        "queue_limit": None,
        "dropped_packets": None,
        "raw": raw,
    }

    delay = re.search(
        r"\bdelay\s+([\d.]+)(ns|us|ms|s)\b",
        root,
    )

    if delay:

        value = float(delay.group(1))

        multiplier = {
            "ns": 0.000001,
            "us": 0.001,
            "ms": 1.0,
            "s": 1000.0,
        }

        result["delay_ms"] = (
            value * multiplier[delay.group(2)]
        )

    loss = re.search(
        r"\bloss\s+([\d.]+)%",
        root,
    )

    if loss:

        result["loss_percent"] = float(
            loss.group(1)
        )

    seed = re.search(
        r"\bseed\s+(\d+)",
        root,
    )

    if seed:

        result["seed"] = int(seed.group(1))

    limit = re.search(
        r"\blimit\s+(\d+)",
        root,
    )

    if limit:

        result["queue_limit"] = int(
            limit.group(1)
        )

    dropped = re.search(
        r"\bdropped\s+(\d+)",
        raw,
    )

    if dropped:

        result["dropped_packets"] = int(
            dropped.group(1)
        )

    return result


def current_state(container):

    return parse_qdisc(
        read_qdisc(container)
    )


def assert_managed_state(state):

    if (
        state["kind"] == "noqueue"
        and state["handle"] == "0:"
    ):
        return

    if (
        state["kind"] == "netem"
        and state["handle"] == HANDLE
    ):
        return

    raise RuntimeError(
        "Unexpected qdisc; refusing to overwrite:\n"
        + state["raw"]
    )


def clear_netem(container):

    state = current_state(container)

    assert_managed_state(state)

    if state["kind"] == "noqueue":

        return

    docker_exec(
        container,
        "tc",
        "qdisc",
        "del",
        "dev",
        INTERFACE,
        "root",
        "handle",
        HANDLE,
    )

    after = current_state(container)

    if after["kind"] != "noqueue":

        raise RuntimeError(
            f"Failed to restore noqueue: {container}"
        )


def apply_netem(container, config):

    clear_netem(container)

    delay = config["delay_ms"]

    loss = config["loss_percent"]

    if delay == 0 and loss == 0:

        return

    args = [
        "tc",
        "qdisc",
        "add",
        "dev",
        INTERFACE,
        "root",
        "handle",
        HANDLE,
        "netem",
        "limit",
        str(config["queue_limit"]),
    ]

    if delay > 0:

        args.extend([
            "delay",
            f"{delay}ms",
        ])

    if loss > 0:

        args.extend([
            "loss",
            "random",
            f"{loss:g}%",
        ])

    args.extend([
        "seed",
        str(config["seed"]),
    ])

    docker_exec(container, *args)


def verify_state(state, config):

    delay = config["delay_ms"]

    loss = config["loss_percent"]

    if delay == 0 and loss == 0:

        return (
            state["kind"] == "noqueue"
            and state["handle"] == "0:"
        )

    return all([
        state["kind"] == "netem",

        state["handle"] == HANDLE,

        math.isclose(
            state["delay_ms"],
            delay,
            abs_tol=0.01,
        ),

        math.isclose(
            state["loss_percent"],
            loss,
            abs_tol=0.001,
        ),

        state["seed"] == config["seed"],

        state["queue_limit"]
        == config["queue_limit"],
    ])


def save_report(report):

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    stamp = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    path = RESULTS_DIR / (
        f"{report['config']['name']}_"
        f"{report['action']}_{stamp}.json"
    )

    path.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    print(f"\nSaved: {path}")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "action",
        choices=[
            "apply",
            "status",
            "verify",
            "clear",
        ],
    )

    parser.add_argument(
        "config",
        help="Configuration name",
    )

    args = parser.parse_args()

    config = load_config(args.config)

    containers = resolve_containers(
        config
    )

    report = {
        "schema_version": 1,
        "action": args.action,
        "started_at": utc_now(),
        "config": config,
        "interface": INTERFACE,
        "direction": "egress",
        "project": PROJECT,
        "nodes": [],
        "errors": [],
    }

    expected = dict(config)

    if args.action == "clear":

        expected["delay_ms"] = 0

        expected["loss_percent"] = 0

    touched = []

    try:

        # Preflight all selected nodes before changes.

        if args.action in ("apply", "clear"):

            for container in containers:

                assert_managed_state(
                    current_state(container)
                )

        for container in containers:

            before = current_state(container)

            if args.action == "apply":

                touched.append(container)

                apply_netem(
                    container,
                    config,
                )

            elif args.action == "clear":

                clear_netem(container)

            after = current_state(container)

            matches = verify_state(
                after,
                expected,
            )

            report["nodes"].append({
                "container": container,
                "before": before,
                "after": after,
                "matches": matches,
            })

            print(
                f"{container}: "
                f"qdisc={after['kind']}, "
                f"delay={after['delay_ms']:g}ms, "
                f"loss={after['loss_percent']:g}%, "
                f"matches={matches}"
            )

            if (
                args.action == "apply"
                and not matches
            ):
                raise RuntimeError(
                    "Applied parameters do not match"
                )

    except Exception as exc:

        report["errors"].append(str(exc))

        # Restore clean state after failed apply.

        if args.action == "apply":

            for container in reversed(touched):

                try:

                    clear_netem(container)

                except Exception as cleanup_error:

                    report["errors"].append(
                        f"Cleanup failed for "
                        f"{container}: "
                        f"{cleanup_error}"
                    )

    report["finished_at"] = utc_now()

    report["passed"] = (
        not report["errors"]
        and len(report["nodes"]) == len(containers)
        and all(
            node["matches"]
            for node in report["nodes"]
        )
    )

    save_report(report)

    print("\nSPRINT7 NETEM")

    print(f"Action: {args.action}")

    print(f"Configuration: {config['name']}")

    print(f"Nodes: {len(containers)}")

    print(f"Delay: {expected['delay_ms']} ms")

    print(f"Loss: {expected['loss_percent']}%")

    print(f"Passed: {report['passed']}")

    for error in report["errors"]:

        print(f"Error: {error}")

    return 0 if report["passed"] else 1


if __name__ == "__main__":

    raise SystemExit(main())