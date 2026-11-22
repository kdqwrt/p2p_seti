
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

EXPERIMENTS = {
    4: 5,
    5: 5,
}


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

        bucket = distance.bit_length() - 1
        distribution[bucket] += 1

    return dict(sorted(distribution.items()))


async def run_trial(count, trial, root):
    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    ports = free_ports(count)

    nodes = []
    started = []

    for index in range(count):
        config = replace(
            base,
            node_state_dir=str(
                root / f"n{count}_trial{trial}_node{index}"
            ),
            log_file=str(
                root / f"n{count}_trial{trial}_node{index}.log"
            ),
            listen_host="127.0.0.1",
            listen_port=ports[index],
            bootstrap_peers=[],
            transport_mode="tcp",
            tls_peers=[],
        )

        node = Node(config)

        # Во время эксперимента фоновое
        # обновление маршрутов не выполняется.
        node._routing_refresh_interval = 3600.0

        nodes.append(node)

    source = nodes[0]
    target = nodes[-1]

    try:
        for node in nodes:
            await node.start()
            started.append(node)

        # Формируем цепочку с конца к началу.
        # Например, для 5 узлов:
        # D -> E, C -> D, B -> C, A -> B.
        for index in range(count - 2, -1, -1):
            current = nodes[index]
            neighbour = nodes[index + 1]

            await current.ping(
                neighbour.local_contact.host,
                neighbour.local_contact.port,
                expected_node_id=neighbour.identity.node_id,
            )

        # Исходный узел должен знать только
        # непосредственного соседа.
        initial_contacts = [
            index
            for index, peer in enumerate(nodes)
            if index != 0
            and source.routing_table.get_contact(
                peer.identity.node_id
            ) is not None
        ]

        assert initial_contacts == [1], (
            f"Unexpected initial contacts: "
            f"{initial_contacts}"
        )

        assert (
            source.routing_table.get_contact(
                target.identity.node_id
            ) is None
        )

        before = bucket_distribution(source)

        # Записываем, какие узлы реально
        # получали FIND_NODE от инициатора.
        queried_node_ids = []

        original_find_node = source.find_node

        async def traced_find_node(
            contact,
            target_node_id,
        ):
            queried_node_ids.append(contact.node_id)

            return await original_find_node(
                contact=contact,
                target_node_id=target_node_id,
            )

        source.find_node = traced_find_node

        result = await source.lookup_node(
            target.identity.node_id,
            collect_trace=True,
        )

        after = bucket_distribution(source)

        discovered = (
            source.routing_table.get_contact(
                target.identity.node_id
            ) is not None
        )

        # Сопоставляем NodeID с номером узла.
        node_numbers = {
            node.identity.node_id: index + 1
            for index, node in enumerate(nodes)
        }

        query_sequence = [
            node_numbers.get(node_id, -1)
            for node_id in queried_node_ids
        ]

        # Проверяем, что каждый промежуточный
        # узел действительно был опрошен.
        required_intermediates = set(
            range(2, count)
        )

        queried = set(query_sequence)

        intermediates_queried = (
            required_intermediates <= queried
        )

        # Последовательность первого обращения
        # к каждому узлу должна идти по цепочке.
        unique_sequence = list(
            dict.fromkeys(query_sequence)
        )

        expected_sequence = list(
            range(2, count + 1)
        )

        chain_verified = (
            unique_sequence == expected_sequence
        )

        multihop = (
            bool(result.found)
            and discovered
            and intermediates_queried
            and chain_verified
            and result.iterations >= count - 1
        )

        return {
            "nodes": count,
            "trial": trial,
            "found": bool(result.found),
            "target_discovered": discovered,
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
            "query_sequence": query_sequence,
            "chain_verified": chain_verified,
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

        for count, trials in EXPERIMENTS.items():
            print()
            print(f"=== {count} NODES ===")

            for trial in range(1, trials + 1):
                row = await run_trial(
                    count,
                    trial,
                    root,
                )

                rows.append(row)

                print(
                    f"Trial {trial:02d}: "
                    f"found={row['found']} "
                    f"multihop={row['multihop']} "
                    f"rpc={row['rpc_count']} "
                    f"iterations={row['iterations']} "
                    f"sequence={row['query_sequence']}"
                )

    json_path = RESULTS / "multihop_extended.json"
    csv_path = RESULTS / "multihop_extended.csv"

    json_path.write_text(
        json.dumps(
            rows,
            ensure_ascii=False,
            indent=2,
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

    confirmed = sum(
        row["multihop"] for row in rows
    )

    print()
    print("=== SUMMARY ===")
    print(f"Total searches: {len(rows)}")
    print(f"Successful: {successful}/{len(rows)}")
    print(f"Confirmed multihop: {confirmed}/{len(rows)}")
    print(f"JSON: {json_path}")
    print(f"CSV: {csv_path}")

    if confirmed != len(rows):
        raise AssertionError(
            "Not all multihop chains were verified"
        )


if __name__ == "__main__":
    asyncio.run(main())
