
import json
from pathlib import Path

import asyncio
import csv
import socket
import tempfile
from dataclasses import replace

from p2p.config import NodeConfig
from p2p.node.node import Node


RESULTS_DIR = (
    Path(__file__).resolve().parent / "results"
)



def build_topology(name: str, count: int = 5) -> dict:
    if count < 3:
        raise ValueError("At least 3 nodes are required")

    if name not in (
        "star",
        "ring",
        "tree",
        "multi-seed",
    ):
        raise ValueError("Unknown topology")

    nodes = []

    for index in range(count):

        if index == 0:
            bootstrap = []

        elif name == "star":
            bootstrap = [0]

        elif name == "ring":
            bootstrap = [index - 1]

        elif name == "tree":
            bootstrap = [(index - 1) // 2]

        else:
            # Первые три узла образуют
            # группу начальных участников.

            if index == 1:
                bootstrap = [0]

            elif index == 2:
                bootstrap = [0, 1]

            else:
                first_seed = (index - 3) % 3
                second_seed = (first_seed + 1) % 3

                bootstrap = [
                    first_seed,
                    second_seed,
                ]

        nodes.append({
            "node": index,
            "bootstrap_nodes": bootstrap,
            "start_order": index + 1,
        })

    return {
        "topology": name,
        "node_count": count,
        "nodes": nodes,

        "seed_indices": (
            [0, 1, 2]
            if name == "multi-seed"
            else [0]
        ),

        "closing_edge": (
            [count - 1, 0]
            if name == "ring"
            else None
        ),
    }



def get_free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def run_topology(name: str) -> None:
    plan = build_topology(name)
    count = plan["node_count"]

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    base = NodeConfig.from_file("configs/node1.json")

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)

        ports = []
        while len(ports) < count:
            port = get_free_port()
            if port not in ports:
                ports.append(port)

        nodes = []
        started = []

        for item in plan["nodes"]:
            index = item["node"]

            bootstrap_peers = [
                {
                    "host": "127.0.0.1",
                    "port": ports[peer_index],
                }
                for peer_index in item["bootstrap_nodes"]
            ]

            config = replace(
                base,
                node_state_dir=str(root / f"node{index}"),
                log_file=str(root / f"node{index}.log"),
                listen_host="127.0.0.1",
                listen_port=ports[index],
                bootstrap_peers=bootstrap_peers,
                transport_mode="tcp",
                tls_peers=[],
            )

            nodes.append(Node(config))

        try:
            # Запускаем узлы в заданном порядке.
            for item in plan["nodes"]:
                index = item["node"]
                node = nodes[index]

                await node.start()
                started.append(node)

                print(
                    f"Started node {index + 1}: "
                    f"127.0.0.1:{ports[index]}"
                )

            # Для ring замыкаем последний узел на первый.
            if name == "ring":
                await nodes[-1].ping(
                    host=nodes[0].local_contact.host,
                    port=nodes[0].local_contact.port,
                )

            # Даём асинхронным проверкам контактов
            # возможность завершиться.
            if started:
                tasks = [
                    task
                    for node in started
                    for task in node._verification_tasks
                ]
                if tasks:
                    await asyncio.gather(
                        *tasks,
                        return_exceptions=True,
                    )

            rows = []
            snapshots = []

            for index, node in enumerate(nodes):
                contacts = []

                for peer_index, peer in enumerate(nodes):
                    if peer_index == index:
                        continue

                    contact = node.routing_table.get_contact(
                        peer.identity.node_id
                    )

                    if contact is None:
                        continue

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

                    bucket_index = distance.bit_length() - 1

                    contacts.append({
                        "peer": peer_index + 1,
                        "node_id": contact.node_id.hex(),
                        "host": contact.host,
                        "port": contact.port,
                        "bucket_index": bucket_index,
                    })

                    rows.append({
                        "topology": name,
                        "node": index + 1,
                        "peer": peer_index + 1,
                        "bucket_index": bucket_index,
                        "peer_node_id": contact.node_id.hex(),
                        "host": contact.host,
                        "port": contact.port,
                    })

                snapshots.append({
                    "node": index + 1,
                    "node_id": node.identity.node_id.hex(),
                    "routing_size": node.routing_table.size(),
                    "bootstrap_nodes": (
                        plan["nodes"][index]["bootstrap_nodes"]
                    ),
                    "contacts": contacts,
                })

                print(
                    f"Node {index + 1}: "
                    f"{node.routing_table.size()} contacts"
                )

            output = {
                "topology": name,
                "node_count": count,
                "plan": plan,
                "snapshots": snapshots,
            }

            json_path = (
                RESULTS_DIR / f"bootstrap_{name}_result.json"
            )

            csv_path = (
                RESULTS_DIR / f"bootstrap_{name}_routing.csv"
            )

            json_path.write_text(
                json.dumps(
                    output,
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
                    fieldnames=[
                        "topology",
                        "node",
                        "peer",
                        "bucket_index",
                        "peer_node_id",
                        "host",
                        "port",
                    ],
                )
                writer.writeheader()
                writer.writerows(rows)

            print("JSON:", json_path)
            print("CSV:", csv_path)

        finally:
            for node in reversed(started):
                await node.stop()


def main():
    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    for name in ("star", "ring"):
        topology = build_topology(name)

        output = RESULTS_DIR / f"bootstrap_{name}_plan.json"

        output.write_text(
            json.dumps(
                topology,
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

        print(f"{name}: {topology['node_count']} nodes")
        print(f"Saved: {output}")



if __name__ == "__main__":
    main()

    asyncio.run(run_topology("star"))
    asyncio.run(run_topology("ring"))

