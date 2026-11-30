
import asyncio
import json
import logging
import socket
from pathlib import Path

import pytest
import pytest_asyncio

from p2p.config import NodeConfig
from p2p.node.node import Node

from p2p.dht.records import (
    create_node_record,
    node_record_key,
)

from p2p.dht.alias_records import (
    create_alias_record,
)


def get_free_ports(count):
    sockets = []

    try:
        for _ in range(count):
            sock = socket.socket()
            sockets.append(sock)
            sock.bind(("127.0.0.1", 0))

        return [
            sock.getsockname()[1]
            for sock in sockets
        ]

    finally:
        for sock in sockets:
            sock.close()


def make_config(tmp_path, name, port):
    template_path = (
        Path(__file__).resolve().parents[2]
        / "configs"
        / "node1.json"
    )

    data = json.loads(
        template_path.read_text(encoding="utf-8")
    )

    data.update({
        "listen_host": "127.0.0.1",
        "listen_port": port,
        "node_state_dir": str(tmp_path / name),
        "bootstrap_peers": [],
        "transport_mode": "ake",
        "tls_peers": [],
        "ake_max_packet": 65536,
        "ake_max_message": 60000,
        "ake_handshake_timeout_ms": 5000,
    })

    config_path = tmp_path / f"{name}.json"

    config_path.write_text(
        json.dumps(data),
        encoding="utf-8",
    )

    return NodeConfig.from_file(config_path)


@pytest_asyncio.fixture
async def ake_dht_nodes(tmp_path):
    ports = get_free_ports(4)

    nodes = [
        Node(
            make_config(
                tmp_path,
                f"node{index + 1}",
                port,
            )
        )
        for index, port in enumerate(ports)
    ]

    try:
        for node in nodes:
            await node.start()

        yield nodes

    finally:
        await asyncio.gather(
            *(node.stop() for node in nodes)
        )


async def connect_nodes(source, destination):
    await source.ping(
        host=destination.local_contact.host,
        port=destination.local_contact.port,
        expected_node_id=destination.identity.node_id,
    )


async def wait_verifications(nodes):
    async def wait_all():
        while True:
            tasks = [
                task
                for node in nodes
                for task in node._verification_tasks
                if not task.done()
            ]

            if not tasks:
                return

            await asyncio.gather(*tasks)

    await asyncio.wait_for(
        wait_all(),
        timeout=10,
    )


def make_record(node):
    return create_node_record(
        identity=node.identity,
        addresses=[
            f"{node.local_contact.host}:"
            f"{node.local_contact.port}"
        ],
        sequence_number=1,
        ttl_seconds=300,
    )


def make_alias(node):
    return create_alias_record(
        identity=node.identity,
        alias="ake-test",
        sequence_number=1,
        ttl_seconds=300,
    )


# 1. Сохранение записи на удалённом узле.

@pytest.mark.asyncio
async def test_ake_store_record(ake_dht_nodes, caplog):
    node1, node2, _, _ = ake_dht_nodes

    record = make_record(node1)
    key = node_record_key(record.node_id)

    assert await node2.dht_storage.get(key) is None

    with caplog.at_level(logging.INFO):
        stored = await node1.store_record(
            contact=node2.local_contact,
            record=record,
        )

    assert stored is True
    assert await node2.dht_storage.get(key) == record

    assert "event=ake_peer_authenticated" in caplog.text
    assert "event=dht_store_success" in caplog.text
    assert "event=tls_peer_authenticated" not in caplog.text


# 2. Получение записи через FIND_VALUE.

@pytest.mark.asyncio
async def test_ake_find_value(ake_dht_nodes, caplog):
    node1, node2, node3, _ = ake_dht_nodes

    record = make_record(node1)
    key = node_record_key(record.node_id)

    await node1.store_record(
        contact=node2.local_contact,
        record=record,
    )

    assert await node3.dht_storage.get(key) is None

    caplog.clear()

    with caplog.at_level(logging.INFO):
        received = await node3.find_value(
            contact=node2.local_contact,
            key=key,
        )

    assert received == record
    assert received.node_id == node1.identity.node_id

    assert "event=ake_peer_authenticated" in caplog.text
    assert "event=dht_find_value" in caplog.text
    assert "event=tls_peer_authenticated" not in caplog.text


# 3. Репликация записи на трёх удалённых узлах.

@pytest.mark.asyncio
async def test_ake_record_replication(ake_dht_nodes):
    publisher, *replicas = ake_dht_nodes

    for replica in replicas:
        await connect_nodes(publisher, replica)

    await wait_verifications(ake_dht_nodes)

    record = make_record(publisher)
    key = node_record_key(record.node_id)

    for replica in replicas:
        assert await replica.dht_storage.get(key) is None

    result = await publisher.publish_record(record)

    assert result.successful is True
    assert result.fully_replicated is True
    assert result.confirmed == 3

    for replica in replicas:
        stored = await replica.dht_storage.get(key)

        assert stored == record


# 4. Поиск отсутствующей записи.

@pytest.mark.asyncio
async def test_ake_missing_value(ake_dht_nodes):
    node1, node2, _, _ = ake_dht_nodes

    key = node_record_key(node1.identity.node_id)

    assert await node2.dht_storage.get(key) is None

    received = await node1.find_value(
        contact=node2.local_contact,
        key=key,
    )

    assert received is None


# 5. Сохранение подписанного псевдонима.

@pytest.mark.asyncio
async def test_ake_store_alias(ake_dht_nodes, caplog):
    node1, node2, _, _ = ake_dht_nodes

    record = make_alias(node1)

    assert await node2.alias_storage.get_all(
        record.alias
    ) == []

    with caplog.at_level(logging.INFO):
        stored = await node1.store_alias(
            contact=node2.local_contact,
            record=record,
        )

    assert stored is True

    records = await node2.alias_storage.get_all(
        record.alias
    )

    assert record in records

    assert "event=ake_peer_authenticated" in caplog.text
    assert "event=alias_store_success" in caplog.text
    assert "event=tls_peer_authenticated" not in caplog.text


# 6. Разрешение псевдонима через DHT.

@pytest.mark.asyncio
async def test_ake_lookup_alias(ake_dht_nodes):
    owner, replica, requester, _ = ake_dht_nodes

    record = make_alias(owner)

    await owner.store_alias(
        contact=replica.local_contact,
        record=record,
    )

    await connect_nodes(requester, replica)
    await wait_verifications(ake_dht_nodes)

    assert await requester.alias_storage.get_all(
        record.alias
    ) == []

    records = await requester.lookup_alias(
        record.alias
    )

    assert record in records

    assert any(
        item.node_id == owner.identity.node_id
        for item in records
    )


# 7. Многошаговый поиск записи.

@pytest.mark.asyncio
async def test_ake_multihop_lookup_value(
    ake_dht_nodes,
    caplog,
):
    requester, intermediate, storage, owner = ake_dht_nodes

    # Формируем цепочку:
    # requester -> intermediate -> storage

    await connect_nodes(requester, intermediate)
    await connect_nodes(intermediate, storage)

    await wait_verifications(ake_dht_nodes)

    # Узел-хранилище изначально неизвестен инициатору.
    assert requester.routing_table.get_contact(
        storage.identity.node_id
    ) is None

    record = make_record(owner)
    key = node_record_key(record.node_id)

    await owner.store_record(
        contact=storage.local_contact,
        record=record,
    )

    assert await requester.dht_storage.get(key) is None
    assert await intermediate.dht_storage.get(key) is None
    assert await storage.dht_storage.get(key) == record

    caplog.clear()

    with caplog.at_level(logging.INFO):
        received = await requester.lookup_value(key)

    assert received == record

    assert await requester.dht_storage.get(key) == record

    lookup_logs = [
        item.getMessage()
        for item in caplog.records
        if (
            item.name == "p2p.node.node"
            and f"local_node={requester.local_node_label}"
            in item.getMessage()
            and "event=dht_find_value"
            in item.getMessage()
        )
    ]

    assert any(
        f"peer_node_id={intermediate.identity.node_id.hex()}"
        in message
        and "found=False" in message
        for message in lookup_logs
    )

    assert any(
        f"peer_node_id={storage.identity.node_id.hex()}"
        in message
        and "found=True" in message
        for message in lookup_logs
    )

    assert "event=ake_peer_authenticated" in caplog.text
    assert "event=tls_peer_authenticated" not in caplog.text
