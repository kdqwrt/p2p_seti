"""Sprint 7: restricted Docker underlay management."""

from __future__ import annotations

import argparse
import ipaddress
import json
import subprocess
import time

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

MANIFEST = ROOT / "docker/sprint7/manifest.json"

RESULT_DIR = (
    ROOT / "experiments/results/sprint7/docker/underlay"
)

PROJECT = "p2p-sprint7"

CHAIN = "P2P_UNDERLAY"

NODE_COUNT = 21

LINK_RADIUS = 5

TCP_TIMEOUT = 2.0

WORKERS = 7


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


def load_nodes() -> list[dict]:

    manifest = json.loads(
        MANIFEST.read_text(encoding="utf-8-sig")
    )

    if manifest["project"] != PROJECT:

        raise RuntimeError("Unexpected Docker project")

    nodes = sorted(
        manifest["nodes"],
        key=lambda node: node["index"],
    )

    if len(nodes) != NODE_COUNT:

        raise RuntimeError("Expected 21 nodes")

    if [node["index"] for node in nodes] != list(
        range(1, NODE_COUNT + 1)
    ):

        raise RuntimeError("Invalid node indexes")

    network = ipaddress.ip_network(
        manifest["subnet"]
    )

    addresses = set()

    for node in nodes:

        expected_name = (
            f"node{node['index']:02d}"
        )

        if node["name"] != expected_name:

            raise RuntimeError("Invalid node name")

        address = ipaddress.IPv4Address(node["ip"])

        if address not in network:

            raise RuntimeError("Address outside testbed")

        if address in addresses:

            raise RuntimeError("Duplicate IP address")

        addresses.add(address)

        if node["port"] != 9100:

            raise RuntimeError("Unexpected node port")

    return nodes


def container_name(node: dict) -> str:

    return f"{PROJECT}-{node['name']}"


def allowed(source: dict, target: dict) -> bool:

    distance = abs(
        source["index"] - target["index"]
    )

    return 0 < distance <= LINK_RADIUS


def check_running(nodes: list[dict]) -> None:

    for node in nodes:

        name = container_name(node)

        result = docker(
            "inspect",
            "--format",
            "{{.State.Running}}",
            name,
        )

        if result.stdout.strip() != "true":

            raise RuntimeError(
                f"{name} is not running"
            )


def iptables(
    node: dict,
    *args: str,
    check: bool = True,
):

    return docker(
        "exec",
        container_name(node),
        "iptables",
        "-w",
        "5",
        *args,
        check=check,
    )


def clear_node(node: dict) -> None:
    """Remove only our dedicated experimental chain."""

    # Read all existing firewall rules.
    result = iptables(
        node,
        "-S",
        check=False,
    )

    if result.returncode != 0:

        raise RuntimeError(
            f"Cannot inspect firewall on {node['name']}: "
            f"{result.stderr.strip()}"
        )

    rules = {
        line.strip()

        for line in result.stdout.splitlines()

        if line.strip()
    }

    # The chain may not exist during the first run.
    if f"-N {CHAIN}" not in rules:

        return

    # Remove all references to our chain
    # from the OUTPUT chain.
    while True:

        result = iptables(
            node,
            "-S",
            "OUTPUT",
            check=False,
        )

        if result.returncode != 0:

            raise RuntimeError(
                f"Cannot inspect OUTPUT on {node['name']}: "
                f"{result.stderr.strip()}"
            )

        output_rules = {
            line.strip()

            for line in result.stdout.splitlines()

            if line.strip()
        }

        if f"-A OUTPUT -j {CHAIN}" not in output_rules:

            break

        iptables(
            node,
            "-D",
            "OUTPUT",
            "-j",
            CHAIN,
        )

    # Remove only our experimental chain.
    iptables(
        node,
        "-F",
        CHAIN,
    )

    iptables(
        node,
        "-X",
        CHAIN,
    )


def restrict_node(
    source: dict,
    nodes: list[dict],
) -> dict:

    clear_node(source)

    blocked = [
        target

        for target in nodes

        if (
            target["index"] != source["index"]
            and not allowed(source, target)
        )
    ]

    iptables(
        source,
        "-N",
        CHAIN,
    )

    for target in blocked:

        iptables(
            source,
            "-A",
            CHAIN,
            "-d",
            f"{target['ip']}/32",
            "-j",
            "DROP",
        )

    iptables(
        source,
        "-A",
        CHAIN,
        "-j",
        "RETURN",
    )

    # Apply the chain before any other OUTPUT rules.
    iptables(
        source,
        "-I",
        "OUTPUT",
        "1",
        "-j",
        CHAIN,
    )

    print(
        f"{source['name']}: "
        f"blocked={len(blocked)}",
        flush=True,
    )

    return {
        "node": source["name"],

        "ip": source["ip"],

        "blocked_targets": [
            target["name"]
            for target in blocked
        ],

        "blocked_ips": [
            target["ip"]
            for target in blocked
        ],
    }


def save_json(filename: str, data) -> None:

    RESULT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = RESULT_DIR / filename

    path.write_text(
        json.dumps(
            data,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ) + "\n",
        encoding="utf-8",
    )

    print("Saved:", path)


def apply_restrictions(nodes: list[dict]) -> None:

    results = []

    for node in nodes:

        results.append(
            restrict_node(node, nodes)
        )

    blocked = sum(
        len(row["blocked_targets"])

        for row in results
    )

    if blocked != 240:

        raise RuntimeError(
            f"Unexpected blocked pair count: {blocked}"
        )

    report = {
        "schema_version": 1,

        "timestamp_ns": time.time_ns(),

        "topology": "linear_radius",

        "link_radius": LINK_RADIUS,

        "node_count": len(nodes),

        "total_pairs": 420,

        "allowed_pairs": 420 - blocked,

        "blocked_pairs": blocked,

        "rules": results,
    }

    save_json("firewall_rules.json", report)

    print("\nUNDERLAY RULES")

    print("Allowed pairs:", 420 - blocked)

    print("Blocked pairs:", blocked)

    print("Restrictions applied: OK")


PROBE_CODE = """
import json
import socket
import sys
import time

targets = json.loads(sys.argv[1])
timeout = float(sys.argv[2])

results = []

for target in targets:

    started = time.monotonic()

    try:

        with socket.create_connection(
            (target["ip"], target["port"]),
            timeout=timeout,
        ):
            pass

    except OSError as exc:

        reachable = False
        error = type(exc).__name__

    else:

        reachable = True
        error = None

    results.append({
        "target": target["name"],
        "target_ip": target["ip"],
        "reachable": reachable,
        "error": error,
        "duration_ms": (
            time.monotonic() - started
        ) * 1000,
    })

print(json.dumps(results, allow_nan=False))
"""


def probe_source(
    source: dict,
    nodes: list[dict],
    restricted: bool,
) -> list[dict]:

    targets = [
        {
            "name": node["name"],
            "ip": node["ip"],
            "port": node["port"],
        }

        for node in nodes

        if node["index"] != source["index"]
    ]

    result = docker(
        "exec",
        container_name(source),
        "python",
        "-c",
        PROBE_CODE,
        json.dumps(targets),
        str(TCP_TIMEOUT),
    )

    measurements = json.loads(
        result.stdout
    )

    if len(measurements) != len(targets):

        raise RuntimeError(
            "Incomplete probe results"
        )

    target_map = {
        node["name"]: node
        for node in nodes
    }

    expected_names = {
        target["name"]
        for target in targets
    }

    returned_names = {
        row["target"]
        for row in measurements
    }

    if returned_names != expected_names:

        raise RuntimeError(
            "Unexpected probe targets"
        )

    rows = []

    for row in measurements:

        target = target_map[row["target"]]

        expected = (
            allowed(source, target)
            if restricted
            else True
        )

        rows.append({
            "source": source["name"],

            "source_ip": source["ip"],

            **row,

            "expected_reachable": expected,

            "matches_expected": (
                row["reachable"] == expected
            ),
        })

    print(
        f"{source['name']}: "
        f"reachable="
        f"{sum(row['reachable'] for row in rows)}/20, "
        f"matches="
        f"{sum(row['matches_expected'] for row in rows)}/20",
        flush=True,
    )

    return rows


def verify(
    nodes: list[dict],
    restricted: bool,
) -> None:

    started = time.monotonic()

    with ThreadPoolExecutor(
        max_workers=WORKERS
    ) as executor:

        futures = [
            executor.submit(
                probe_source,
                source,
                nodes,
                restricted,
            )

            for source in nodes
        ]

        rows = []

        for future in futures:

            rows.extend(
                future.result()
            )

    reachable = sum(
        row["reachable"]

        for row in rows
    )

    mismatches = [
        row

        for row in rows

        if not row["matches_expected"]
    ]

    passed = (
        len(rows) == 420
        and not mismatches
    )

    report = {
        "schema_version": 1,

        "timestamp_ns": time.time_ns(),

        "restricted": restricted,

        "link_radius": (
            LINK_RADIUS if restricted else None
        ),

        "node_count": len(nodes),

        "tcp_timeout_seconds": TCP_TIMEOUT,

        "total_pairs": len(rows),

        "reachable_pairs": reachable,

        "unreachable_pairs": (
            len(rows) - reachable
        ),

        "mismatches": len(mismatches),

        "duration_ms": (
            time.monotonic() - started
        ) * 1000,

        "measurements": rows,

        "mismatch_details": mismatches,

        "passed": passed,
    }

    filename = (
        "restricted_matrix.json"
        if restricted
        else "baseline_matrix.json"
    )

    save_json(filename, report)

    print("\nUNDERLAY VERIFICATION")

    print("Restricted:", restricted)

    print("Total pairs:", len(rows))

    print("Reachable:", reachable)

    print("Unreachable:", len(rows) - reachable)

    print("Mismatches:", len(mismatches))

    print("Passed:", passed)

    if not passed:

        raise SystemExit(1)


def main() -> None:

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "action",
        choices=(
            "baseline",
            "restrict",
            "verify",
            "clear",
        ),
    )

    args = parser.parse_args()

    nodes = load_nodes()

    check_running(nodes)

    if args.action == "baseline":

        verify(
            nodes,
            restricted=False,
        )

    elif args.action == "restrict":

        apply_restrictions(nodes)

    elif args.action == "verify":

        verify(
            nodes,
            restricted=True,
        )

    elif args.action == "clear":

        for node in nodes:

            clear_node(node)

            print(
                f"{node['name']}: rules cleared",
                flush=True,
            )

        print("Underlay restrictions removed: OK")


if __name__ == "__main__":

    try:

        main()

    except subprocess.CalledProcessError as exc:

        print(
            "Docker command failed:",
            exc.returncode,
        )

        print(exc.stderr)

        raise SystemExit(1) from exc