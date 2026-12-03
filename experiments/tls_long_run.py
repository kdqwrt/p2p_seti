
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import math
import socket
import statistics
import time

from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)

from p2p.monitoring.rpc_diagnostics import classify_rpc_error


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "experiments" / "results"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def free_ports(count):
    sockets = []

    try:
        for _ in range(count):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)

        return [s.getsockname()[1] for s in sockets]
    finally:
        for sock in sockets:
            sock.close()


def summarize_samples(samples, elapsed_seconds):
    successful = [
        item["latency_ms"]
        for item in samples
        if item["success"]
    ]

    total = len(samples)
    success_count = len(successful)
    failed = total - success_count

    ordered = sorted(successful)

    p95 = (
        ordered[math.ceil(0.95 * len(ordered)) - 1]
        if ordered else None
    )

    return {
        "total": total,
        "successful": success_count,
        "failed": failed,
        "success_rate": (
            success_count / total if total else 0.0
        ),
        "elapsed_seconds": elapsed_seconds,
        "throughput_rps": (
            total / elapsed_seconds
            if elapsed_seconds > 0 else 0.0
        ),
        "mean_latency_ms": (
            statistics.mean(successful)
            if successful else None
        ),
        "median_latency_ms": (
            statistics.median(successful)
            if successful else None
        ),
        "p95_latency_ms": p95,
        "max_latency_ms": (
            max(successful) if successful else None
        ),
    }


def save_results(samples, report, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)

    csv_path = output_dir / "e6_long_run.csv"
    json_path = output_dir / "e6_long_run.json"

    fields = [
        "round",
        "request",
        "timestamp_utc",
        "latency_ms",
        "success",
        "error_category",
    ]

    with csv_path.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fields,
        )
        writer.writeheader()
        writer.writerows(samples)

    json_path.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    return csv_path, json_path


async def run_experiment(
    rounds=6,
    requests_per_round=20,
    output_dir=RESULTS,
):
    if rounds < 1 or requests_per_round < 1:
        raise ValueError(
            "Rounds and requests must be positive"
        )

    output_dir = Path(output_dir)

    # Временные состояния позволяют не изменять
    # существующие файлы основных узлов.
    import tempfile

    with tempfile.TemporaryDirectory(
        prefix="p2p_e6_"
    ) as temporary:
        temp_dir = Path(temporary)

        base = NodeConfig.from_file(
            str(ROOT / "configs" / "node1.json")
        )

        states = [
            temp_dir / "node1",
            temp_dir / "node2",
        ]

        identities = [
            load_or_create_identity(state)
            for state in states
        ]

        certificates = [
            ensure_tls_certificate(identity, state)
            for identity, state in zip(
                identities, states
            )
        ]

        ports = free_ports(2)
        nodes = []
        started = []

        for i in range(2):
            peer = 1 - i

            config = replace(
                base,
                node_state_dir=str(states[i]),
                log_file=str(
                    temp_dir / f"node{i + 1}.log"
                ),
                listen_host="127.0.0.1",
                listen_port=ports[i],
                bootstrap_peers=[],
                transport_mode="tls",
                tls_peers=[],
            )

            node = Node(
                config,
                tls_client_context=(
                    create_client_identity_ssl_context(
                        identities[i],
                        certificates[i],
                        [certificates[peer]],
                    )
                ),
                tls_server_context=(
                    create_server_identity_ssl_context(
                        identities[i],
                        certificates[i],
                        [certificates[peer]],
                    )
                ),
                allowed_node_ids={
                    identities[peer].node_id
                },
            )

            nodes.append(node)

        node1, node2 = nodes
        samples = []
        started_at = utc_now()

        try:
            for node in nodes:
                await node.start()
                started.append(node)



            start = time.perf_counter()

            for round_number in range(1, rounds + 1):
                for request_number in range(
                    1, requests_per_round + 1
                ):
                    request_start = time.perf_counter()

                    success = False
                    error_category = ""

                    try:
                        await node1.ping(
                            host="127.0.0.1",
                            port=ports[1],
                            expected_node_id=(
                                identities[1].node_id
                            ),
                            update_routing=False,
                        )
                        success = True

                    except Exception as exc:
                        error_category = (
                            classify_rpc_error(exc)
                        )

                    latency_ms = (
                        time.perf_counter()
                        - request_start
                    ) * 1000

                    samples.append({
                        "round": round_number,
                        "request": request_number,
                        "timestamp_utc": utc_now(),
                        "latency_ms": round(latency_ms, 3),
                        "success": success,
                        "error_category": error_category,
                    })

                completed = len(samples)
                failures = sum(
                    not item["success"]
                    for item in samples
                )

                print(
                    f"Round {round_number}/{rounds}: "
                    f"{completed} requests, "
                    f"{failures} failures"
                )

            elapsed = time.perf_counter() - start


        finally:
            for node in reversed(started):
                await node.stop()

        summary = summarize_samples(samples, elapsed)

        report = {
            "experiment": "TLS two-node stability pilot",
            "started_at_utc": started_at,
            "finished_at_utc": utc_now(),
            "rounds": rounds,
            "requests_per_round": requests_per_round,
            "node_count": 2,
            "summary": summary,
        }

        csv_path, json_path = save_results(
            samples, report, output_dir
        )

        print("\n========== TLS PILOT RESULTS ==========")
        print(f"Requests:    {summary['total']}")
        print(f"Successful:  {summary['successful']}")
        print(f"Failed:      {summary['failed']}")
        print(
            f"Success rate: "
            f"{summary['success_rate']:.2%}"
        )
        print(
            f"Throughput:  "
            f"{summary['throughput_rps']:.2f} RPS"
        )
        print(
            f"Mean latency: "
            f"{summary['mean_latency_ms']} ms"
        )
        print(f"CSV:  {csv_path}")
        print(f"JSON: {json_path}")
        print("==================================")

        return report


def main():
    parser = argparse.ArgumentParser(
        description="E6-6 TLS stability experiment"
    )

    parser.add_argument(
        "--rounds",
        type=int,
        default=6,
    )

    parser.add_argument(
        "--requests",
        type=int,
        default=20,
    )

    args = parser.parse_args()

    report = asyncio.run(
        run_experiment(
            rounds=args.rounds,
            requests_per_round=args.requests,
        )
    )

    if report["summary"]["failed"] > 0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
