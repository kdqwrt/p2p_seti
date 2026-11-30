
import asyncio
import json
import logging
import socket
from pathlib import Path

import pytest
import pytest_asyncio

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.transport.connection import RpcError


def get_free_ports():
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))

        return (
            first.getsockname()[1],
            second.getsockname()[1],
        )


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
async def ake_nodes(tmp_path):
    port1, port2 = get_free_ports()

    node1 = Node(
        make_config(tmp_path, "node1", port1)
    )

    node2 = Node(
        make_config(tmp_path, "node2", port2)
    )

    try:
        await node1.start()
        await node2.start()

        yield node1, node2

    finally:
        await asyncio.gather(
            node1.stop(),
            node2.stop(),
        )


@pytest.mark.asyncio
async def test_ake_ping_pong(ake_nodes, caplog):
    node1, node2 = ake_nodes

    with caplog.at_level(logging.INFO):
        rtt = await node1.ping(
            host=node2.local_contact.host,
            port=node2.local_contact.port,
            expected_node_id=node2.identity.node_id,
        )

    assert rtt > 0

    assert node1.routing_table.get_contact(
        node2.identity.node_id
    ) is not None

    assert "event=ake_peer_authenticated" in caplog.text
    assert "event=ping_success" in caplog.text
    assert "event=tls_peer_authenticated" not in caplog.text

    assert node1.tls_client_context is None
    assert node2.tls_server_context is None


@pytest.mark.asyncio
async def test_ake_bidirectional_ping(ake_nodes):
    node1, node2 = ake_nodes

    await node1.ping(
        host=node2.local_contact.host,
        port=node2.local_contact.port,
        expected_node_id=node2.identity.node_id,
    )

    await node2.ping(
        host=node1.local_contact.host,
        port=node1.local_contact.port,
        expected_node_id=node1.identity.node_id,
    )

    assert node1.routing_table.get_contact(
        node2.identity.node_id
    ) is not None

    assert node2.routing_table.get_contact(
        node1.identity.node_id
    ) is not None


@pytest.mark.asyncio
async def test_ake_find_node(ake_nodes, caplog):
    node1, node2 = ake_nodes

    await node2.ping(
        host=node1.local_contact.host,
        port=node1.local_contact.port,
        expected_node_id=node1.identity.node_id,
    )

    with caplog.at_level(logging.INFO):
        contacts = await node1.find_node(
            contact=node2.local_contact,
            target_node_id=node1.identity.node_id,
        )

    assert isinstance(contacts, list)

    assert len(contacts) <= node1.config.k_bucket_size

    assert "event=find_node_success" in caplog.text
    assert "event=ake_peer_authenticated" in caplog.text
    assert "event=tls_peer_authenticated" not in caplog.text


@pytest.mark.asyncio
async def test_ake_rejects_wrong_node_id(ake_nodes):
    node1, node2 = ake_nodes

    wrong_node_id = bytes(
        value ^ 0xFF
        for value in node2.identity.node_id
    )

    with pytest.raises(RpcError):
        await node1.ping(
            host=node2.local_contact.host,
            port=node2.local_contact.port,
            expected_node_id=wrong_node_id,
        )

    assert node1.routing_table.get_contact(
        wrong_node_id
    ) is None


@pytest.mark.asyncio
async def test_ake_requires_expected_node_id(ake_nodes):
    node1, node2 = ake_nodes

    with pytest.raises(
        RpcError,
        match="Expected NodeID",
    ):
        await node1.ping(
            host=node2.local_contact.host,
            port=node2.local_contact.port,
        )


@pytest.mark.asyncio
async def test_ake_creates_fresh_sessions(ake_nodes, caplog):
    node1, node2 = ake_nodes

    # Заранее проверяем контакты обоих узлов.
    await node1.ping(
        host=node2.local_contact.host,
        port=node2.local_contact.port,
        expected_node_id=node2.identity.node_id,
    )

    await node2.ping(
        host=node1.local_contact.host,
        port=node1.local_contact.port,
        expected_node_id=node1.identity.node_id,
    )

    # Дожидаемся завершения фоновых проверок.
    for node in (node1, node2):
        while node._verification_tasks:
            await asyncio.wait_for(
                asyncio.gather(
                    *tuple(node._verification_tasks)
                ),
                timeout=5,
            )

    # Удаляем логи предварительных соединений.
    caplog.clear()

    # Создаём три независимые AKE-сессии.
    with caplog.at_level(logging.INFO):
        for _ in range(3):
            await node1.ping(
                host=node2.local_contact.host,
                port=node2.local_contact.port,
                expected_node_id=node2.identity.node_id,
                update_routing=False,
            )

    sessions = []

    for record in caplog.records:
        message = record.getMessage()

        if (
            record.name == "p2p.transport.connection"
            and f"local_node={node1.local_node_label}" in message
            and "event=ake_peer_authenticated" in message
            and "session_id=" in message
        ):
            session_id = (
                message.split("session_id=", 1)[1]
                .split()[0]
            )

            sessions.append(session_id)

    # Проверяем количество созданных сессий.
    assert len(sessions) == 3

    # Все идентификаторы должны быть уникальными.
    assert len(set(sessions)) == 3

    # Каждый идентификатор содержит 32 байта.
    assert all(
        len(session_id) == 64
        for session_id in sessions
    )
