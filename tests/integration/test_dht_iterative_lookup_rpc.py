
import socket
import time

import pytest

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.dht.records import (
    create_node_record,
    node_record_key,
)


def get_free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def make_config(state_dir, port):
    return NodeConfig(
        node_state_dir=str(state_dir),
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=[],
        node_id_bits=256,
        k_bucket_size=4,
        alpha=3,
        connect_timeout_ms=2000,
        read_timeout_ms=3000,
        ping_timeout_ms=2000,
        max_frame_payload=65536,
        protocol_version=1,
        log_level="WARNING",
        log_file=str(state_dir / "node.log"),
    )


@pytest.mark.asyncio
async def test_iterative_find_value_through_three_nodes(tmp_path):
    """N1 находит запись на N3 через N2."""

    ports = set()
    while len(ports) < 3:
        ports.add(get_free_port())

    port1, port2, port3 = sorted(ports)

    node1 = Node(make_config(tmp_path / "node1", port1))
    node2 = Node(make_config(tmp_path / "node2", port2))
    node3 = Node(make_config(tmp_path / "node3", port3))

    started = []

    try:
        for node in (node1, node2, node3):
            await node.start()
            started.append(node)

        # Создаём цепочку N1 -> N2 -> N3.
        await node1.ping(
            node2.local_contact.host,
            node2.local_contact.port,
            expected_node_id=node2.identity.node_id,
        )

        await node2.ping(
            node3.local_contact.host,
            node3.local_contact.port,
            expected_node_id=node3.identity.node_id,
        )

        # N1 не должен заранее знать N3.
        assert node1.routing_table.get_contact(
            node3.identity.node_id
        ) is None

        # Создаём подписанную запись владельца N3.
        record = create_node_record(
            identity=node3.identity,
            addresses=[f"127.0.0.1:{port3}"],
            sequence_number=1,
            now=int(time.time()),
        )

        key = node_record_key(node3.identity.node_id)

        # Сохраняем запись только на N3.
        await node3.dht_storage.put(record)

        assert await node1.dht_storage.get(key) is None
        assert await node2.dht_storage.get(key) is None
        assert await node3.dht_storage.get(key) == record

        # N2 возвращает N1 контакт N3.
        missing_record, contacts = await node1.find_value(
            node2.local_contact,
            key,
            return_contacts=True,
        )

        assert missing_record is None
        assert any(
            contact.node_id == node3.identity.node_id
            for contact in contacts
        )

        # N1 должен получить запись с N3 через N2.
        found_record = await node1.lookup_value(key)

        assert found_record == record
        assert found_record.signature == record.signature

    finally:
        for node in reversed(started):
            await node.stop()



@pytest.mark.asyncio
async def test_iterative_find_value_missing_record(tmp_path):
    """Поиск отсутствующей записи возвращает None."""

    ports = set()
    while len(ports) < 3:
        ports.add(get_free_port())

    port1, port2, port3 = sorted(ports)

    nodes = [
        Node(make_config(tmp_path / f"node{i}", port))
        for i, port in enumerate((port1, port2, port3), 1)
    ]

    started = []

    try:
        for node in nodes:
            await node.start()
            started.append(node)

        node1, node2, node3 = nodes

        await node1.ping(
            node2.local_contact.host,
            node2.local_contact.port,
            expected_node_id=node2.identity.node_id,
        )

        await node2.ping(
            node3.local_contact.host,
            node3.local_contact.port,
            expected_node_id=node3.identity.node_id,
        )

        # Валидный ключ, для которого нет записи.
        missing_key = b"\xff" * 32

        for node in nodes:
            assert await node.dht_storage.get(missing_key) is None

        result = await node1.lookup_value(missing_key)

        assert result is None

    finally:
        for node in reversed(started):
            await node.stop()



@pytest.mark.asyncio
async def test_iterative_find_value_alternative_path(tmp_path):
    """Поиск продолжается после отказа одного из узлов."""

    ports = set()
    while len(ports) < 4:
        ports.add(get_free_port())

    nodes = [
        Node(make_config(tmp_path / f"node{i}", port))
        for i, port in enumerate(sorted(ports), 1)
    ]

    node1, node2, node3, node4 = nodes
    started = []

    try:
        for node in nodes:
            await node.start()
            started.append(node)

        # N1 знает N2 и N3.
        await node1.ping(
            node2.local_contact.host,
            node2.local_contact.port,
            expected_node_id=node2.identity.node_id,
        )

        await node1.ping(
            node3.local_contact.host,
            node3.local_contact.port,
            expected_node_id=node3.identity.node_id,
        )

        # N3 знает N4, а N1 пока не знает N4.
        await node3.ping(
            node4.local_contact.host,
            node4.local_contact.port,
            expected_node_id=node4.identity.node_id,
        )

        assert node1.routing_table.get_contact(
            node4.identity.node_id
        ) is None

        record = create_node_record(
            identity=node4.identity,
            addresses=[
                f"127.0.0.1:{node4.local_contact.port}"
            ],
            sequence_number=1,
            now=int(time.time()),
        )

        key = node_record_key(node4.identity.node_id)
        await node4.dht_storage.put(record)

        # Отключаем один из известных N1 узлов.
        await node2.stop()
        started.remove(node2)

        # Проверяем, что запись отсутствует локально.
        assert await node1.dht_storage.get(key) is None
        assert await node3.dht_storage.get(key) is None

        # Поиск должен пройти через N3 к N4.
        found = await node1.lookup_value(key)

        assert found == record

    finally:
        for node in reversed(started):
            await node.stop()
