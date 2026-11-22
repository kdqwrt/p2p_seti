
import asyncio
import csv
import json
import socket
import sys
import tempfile

from collections import Counter
from dataclasses import replace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from p2p.config import NodeConfig
from p2p.node.node import Node


RESULTS = ROOT / "experiments" / "results"
TRIALS = 10


def free_ports(count):
    sockets = []

    try:
        for _ in range(count):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)

        return [sock.getsockname()[1] for sock in sockets]

    finally:
        for sock in sockets:
            sock.close()


def bucket_distribution(node):
    distribution = Counter()

    for contact in node.routing_table.closest(
        node.identity.node_id,
        limit=256,
    ):
        distance = int.from_bytes(
            bytes(
                a ^ b
                for a, b in zip(
                    node.identity.node_id,
                    contact.node_id,
                )
            ),
            "big",
        )

        distribution[distance.bit_length() - 1] += 1

    return dict(sorted(distribution.items()))


async def run_trial(number, root):
    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    ports = free_ports(3)
    nodes = []
    started = []

    for index in range(3):
        config = replace(
            base,
            node_state_dir=str(
                root / f"trial{number}_node{index}"
            ),
            log_file=str(
                root / f"trial{number}_node{index}.log"
            ),
            listen_host="127.0.0.1",
            listen_port=ports[index],
            bootstrap_peers=[],
            transport_mode="tcp",
            tls_peers=[],
        )

        node = Node(config)

        # Не допускаем фонового refresh во время замера.
        node._routing_refresh_interval = 3600.0
        nodes.append(node)

    a, b, c = nodes

    try:
        for node in nodes:
            await node.start()
            started.append(node)

        # Формируем цепочку B -> C, A -> B.
        await b.ping(
            c.local_contact.host,
            c.local_contact.port,
            expected_node_id=c.identity.node_id,
        )

        await a.ping(
            b.local_contact.host,
            b.local_contact.port,
            expected_node_id=b.identity.node_id,
        )

        initial_target_known = (
            a.routing_table.get_contact(
                c.identity.node_id
            ) is not None
        )

        if initial_target_known:
            raise AssertionError(
                "Target was known before lookup"
            )

        before = bucket_distribution(a)

        result = await a.lookup_node(
            c.identity.node_id,
            collect_trace=True,
        )

        target_discovered = (
            a.routing_table.get_contact(
                c.identity.node_id
            ) is not None
        )

        after = bucket_distribution(a)

        # Строгий критерий: цель ранее не была известна,
        # после поиска найдена, выполнено не меньше
        # двух итераций.
        multihop = (
            not initial_target_known
            and result.found
            and target_discovered
            and result.iterations >= 2
        )

        return {
            "trial": number,
            "found": result.found,
            "target_discovered": target_discovered,
            "multihop": multihop,
            "rpc_count": result.rpc_count,
            "iterations": result.iterations,
            "timeouts": result.timeouts,
            "duration_ms": round(
                result.duration_ms, 3
            ),
            "contacts_count": len(
                result.closest_contacts
            ),
            "routing_before": sum(before.values()),
            "routing_after": sum(after.values()),
            "buckets_before": before,
            "buckets_after": after,
        }

    finally:
        for node in reversed(started):
            await node.stop()


async def main():
    RESULTS.mkdir(
        parents=True,
        exist_ok=True,
    )

    rows = []

    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)

        for number in range(1, TRIALS + 1):
            row = await run_trial(number, root)
            rows.append(row)

            print(
                f"Trial {number:02d}: "
                f"found={row['found']} "
                f"multihop={row['multihop']} "
                f"rpc={row['rpc_count']} "
                f"iterations={row['iterations']} "
                f"contacts={row['contacts_count']}"
            )

    json_path = RESULTS / "multihop_pilot.json"
    csv_path = RESULTS / "multihop_pilot.csv"

    json_path.write_text(
        json.dumps(
            rows,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    with csv_path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0]),
        )

        writer.writeheader()
        writer.writerows(rows)

    successful = sum(
        row["found"] for row in rows
    )

    multihop_count = sum(
        row["multihop"] for row in rows
    )

    print()
    print(f"Successful searches: {successful}/{TRIALS}")
    print(f"Multihop searches: {multihop_count}/{TRIALS}")
    print(f"JSON: {json_path}")
    print(f"CSV: {csv_path}")

    if multihop_count < TRIALS:
        raise AssertionError(
            "Fewer than 10 confirmed multihop searches"
        )


if __name__ == "__main__":
    asyncio.run(main())
