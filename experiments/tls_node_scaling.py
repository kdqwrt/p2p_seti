
from __future__ import annotations

import asyncio
import csv
import json
import logging
import socket
import sys
import tempfile
import time
from dataclasses import replace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.metrics.rpc_metrics import RPCMetrics
from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)


NODE_COUNTS = (2, 5, 10)
REQUESTS = 40
CONCURRENCY = 5
TRIALS = 3

RESULTS_DIR = ROOT / "experiments" / "results"


def free_ports(count: int) -> list[int]:
    sockets = []

    try:
        for _ in range(count):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)

        return [
            sock.getsockname()[1]
            for sock in sockets
        ]
    finally:
        for sock in sockets:
            sock.close()


async def run_trial(
    count: int,
    trial: int,
    root: Path,
) -> dict:
    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    trial_dir = root / f"nodes_{count}_trial_{trial}"
    trial_dir.mkdir(parents=True, exist_ok=True)

    ports = free_ports(count)

    states = [
        trial_dir / f"node_{index}"
        for index in range(count)
    ]

    identities = [
        load_or_create_identity(state)
        for state in states
    ]

    certificates = [
        ensure_tls_certificate(identity, state)
        for identity, state in zip(identities, states)
    ]

    nodes = []
    started = []

    metrics = RPCMetrics()
    semaphore = asyncio.Semaphore(CONCURRENCY)

    try:
        for index in range(count):
            identity = identities[index]
            certificate = certificates[index]

            trusted_certificates = [
                certificates[peer_index]
                for peer_index in range(count)
                if peer_index != index
            ]

            allowed_ids = {
                identities[peer_index].node_id
                for peer_index in range(count)
                if peer_index != index
            }

            config = replace(
                base,
                node_state_dir=str(states[index]),
                log_file=str(
                    trial_dir / f"node_{index}.log"
                ),
                listen_host="127.0.0.1",
                listen_port=ports[index],
                bootstrap_peers=[],
                transport_mode="tls",
                tls_peers=[],
            )

            node = Node(
                config,
                tls_client_context=(
                    create_client_identity_ssl_context(
                        identity,
                        certificate,
                        trusted_certificates,
                    )
                ),
                tls_server_context=(
                    create_server_identity_ssl_context(
                        identity,
                        certificate,
                        trusted_certificates,
                    )
                ),
                allowed_node_ids=allowed_ids,
            )

            nodes.append(node)

        for node in nodes:
            await node.start()
            started.append(node)

        source = nodes[0]
        targets = nodes[1:]

        # Прогрев: по одному запросу к каждому адресату.
        # Эти запросы не входят в измерения.
        for target in targets:
            await source.ping(
                host=target.local_contact.host,
                port=target.local_contact.port,
                update_routing=False,
                expected_node_id=target.identity.node_id,
            )

        async def measured_ping(target):
            async with semaphore:
                return await metrics.measure(
                    "PING",
                    lambda: source.ping(
                        host=target.local_contact.host,
                        port=target.local_contact.port,
                        update_routing=False,
                        expected_node_id=target.identity.node_id,
                    ),
                )

        started_at = time.perf_counter()

        results = await asyncio.gather(
            *[
                measured_ping(targets[index % len(targets)])
                for index in range(REQUESTS)
            ],
            return_exceptions=True,
        )

        duration = time.perf_counter() - started_at
        stats = metrics.stats("PING")

        errors = [
            result
            for result in results
            if isinstance(result, BaseException)
        ]

        if errors:
            print(
                "First RPC error:",
                type(errors[0]).__name__,
                str(errors[0]),
            )

        if stats.total != REQUESTS:
            raise AssertionError(
                f"Expected {REQUESTS} RPC, got {stats.total}"
            )

        if stats.failed:
            raise AssertionError(
                f"{stats.failed} RPC requests failed"
            )

        rps = (
            stats.successful / duration
            if duration > 0 else 0.0
        )

        row = {
            "nodes": count,
            "trial": trial,
            "requests": stats.total,
            "successful": stats.successful,
            "failed": stats.failed,
            "concurrency": CONCURRENCY,
            "duration_s": round(duration, 4),
            "rps": round(rps, 3),
            "mean_ms": round(stats.mean_ms, 3),
            "median_ms": round(stats.median_ms, 3),
            "p95_ms": round(stats.p95_ms, 3),
        }

        print(
            f"Nodes={count:2d} "
            f"trial={trial} "
            f"success={stats.successful}/{REQUESTS} "
            f"RPS={rps:.2f} "
            f"mean={stats.mean_ms:.2f}ms "
            f"p95={stats.p95_ms:.2f}ms"
        )

        return row

    finally:
        for node in reversed(started):
            await node.stop()


async def main():
    logging.basicConfig(level=logging.ERROR)

    rows = []

    with tempfile.TemporaryDirectory(
        prefix="p2p-e5-scaling-"
    ) as temp:
        root = Path(temp)

        for count in NODE_COUNTS:
            print(f"\n========== {count} TLS NODES ==========")

            for trial in range(1, TRIALS + 1):
                row = await run_trial(
                    count=count,
                    trial=trial,
                    root=root,
                )
                rows.append(row)

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    csv_path = RESULTS_DIR / "tls_node_scaling.csv"
    json_path = RESULTS_DIR / "tls_node_scaling.json"

    with csv_path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys()),
        )
        writer.writeheader()
        writer.writerows(rows)

    json_path.write_text(
        json.dumps(
            rows,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )

    print("\n========== E5-5 SUMMARY ==========")

    for count in NODE_COUNTS:
        samples = [
            row for row in rows
            if row["nodes"] == count
        ]

        mean_rps = sum(
            row["rps"] for row in samples
        ) / len(samples)

        mean_latency = sum(
            row["mean_ms"] for row in samples
        ) / len(samples)

        mean_p95 = sum(
            row["p95_ms"] for row in samples
        ) / len(samples)

        print(
            f"Nodes={count:2d}: "
            f"RPS={mean_rps:.2f}, "
            f"mean={mean_latency:.2f}ms, "
            f"p95(avg)={mean_p95:.2f}ms"
        )

    print(f"\nCSV: {csv_path}")
    print(f"JSON: {json_path}")


if __name__ == "__main__":
    asyncio.run(main())
