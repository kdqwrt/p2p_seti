
import socket
from dataclasses import replace
import asyncio
from unittest.mock import AsyncMock
import pytest

from p2p.config import NodeConfig
from p2p.node.node import Node


def get_free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.asyncio
async def test_routing_refresh_discovers_new_contact(tmp_path):
    # Используем существующую конфигурацию проекта,
    # но создаём независимые тестовые узлы.
    base = NodeConfig.from_file("configs/node1.json")

    ports = []
    while len(ports) < 3:
        port = get_free_port()
        if port not in ports:
            ports.append(port)

    nodes = []

    for i in range(3):
        config = replace(
            base,
            node_state_dir=str(tmp_path / f"node{i}"),
            log_file=str(tmp_path / f"node{i}.log"),
            listen_host="127.0.0.1",
            listen_port=ports[i],
            bootstrap_peers=[],
            transport_mode="tcp",
            tls_peers=[],
        )

        nodes.append(Node(config))

    node_a, node_b, node_c = nodes
    started = []

    try:
        for node in nodes:
            await node.start()
            started.append(node)

        # B узнаёт C.
        await node_b.ping(
            host=node_c.local_contact.host,
            port=node_c.local_contact.port,
        )

        # A узнаёт только B.
        await node_a.ping(
            host=node_b.local_contact.host,
            port=node_b.local_contact.port,
        )

        assert (
            node_b.routing_table.get_contact(
                node_c.identity.node_id
            ) is not None
        )

        # До обновления A ещё не знает C.
        assert (
            node_a.routing_table.get_contact(
                node_c.identity.node_id
            ) is None
        )

        # Опубликованных записей нет.
        assert await node_a.published_registry.list_active() == []

        # Запускаем реальный self-lookup.
        await node_a.refresh_routing_table()

        # A должен обнаружить C через B.
        discovered = node_a.routing_table.get_contact(
            node_c.identity.node_id
        )

        assert discovered is not None
        assert discovered.node_id == node_c.identity.node_id

        # DHT-записи для обнаружения не понадобились.
        assert await node_a.published_registry.list_active() == []

    finally:
        for node in reversed(started):
            await node.stop()



@pytest.mark.asyncio
async def test_routing_refresh_lifecycle(tmp_path):
    """
    Проверяет автоматический запуск и остановку
    обновления маршрутов без DHT-публикаций.
    """

    base = NodeConfig.from_file("configs/node1.json")

    config = replace(
        base,
        node_state_dir=str(tmp_path / "refresh_node"),
        log_file=str(tmp_path / "refresh_node.log"),
        listen_host="127.0.0.1",
        listen_port=get_free_port(),
        bootstrap_peers=[],
        transport_mode="tcp",
        tls_peers=[],
    )

    node = Node(config)

    # Уменьшаем интервал только для теста.
    node._routing_refresh_interval = 0.01

    refresh_completed = asyncio.Event()

    async def fake_refresh():
        refresh_completed.set()

    node.refresh_routing_table = AsyncMock(
        side_effect=fake_refresh
    )

    started = False
    task = None

    try:
        await node.start()
        started = True

        # Проверяем автоматический запуск задачи.
        task = node._routing_refresh_task

        assert task is not None
        assert not task.done()

        # У узла нет опубликованных записей.
        assert (
            await node.published_registry.list_active()
            == []
        )

        # Ожидаем периодическое обновление.
        await asyncio.wait_for(
            refresh_completed.wait(),
            timeout=2.0,
        )

        assert node.refresh_routing_table.await_count >= 1

    finally:
        if started:
            await node.stop()

    # Проверяем корректную остановку задачи.
    assert task is not None
    assert task.done()
    assert task.cancelled()

    assert node._routing_refresh_task is None
