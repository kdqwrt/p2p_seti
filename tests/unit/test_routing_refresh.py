
import asyncio
from unittest.mock import AsyncMock

import pytest

from p2p.node.node import Node


@pytest.mark.asyncio
async def test_routing_refresh_without_published_records():
    """
    Проверяем, что периодический рефреш работает
    без опубликованных DHT-записей.
    """

    node = object.__new__(Node)

    node.local_node_label = "test-node"
    node._routing_refresh_interval = 0.01

    refresh_completed = asyncio.Event()

    async def fake_refresh():
        refresh_completed.set()

    node.refresh_routing_table = AsyncMock(
        side_effect=fake_refresh
    )

    # PublishedRecordRegistry намеренно не создаётся.
    # Обновление маршрутов не должно от него зависеть.

    task = asyncio.create_task(
        node._routing_refresh_loop()
    )

    try:
        # Ждём первого периодического обновления.
        await asyncio.wait_for(
            refresh_completed.wait(),
            timeout=1.0,
        )

        assert node.refresh_routing_table.await_count >= 1

    finally:
        # Фоновая задача должна корректно отменяться.
        task.cancel()

        await asyncio.gather(
            task,
            return_exceptions=True,
        )

    assert task.cancelled()



@pytest.mark.asyncio
async def test_routing_refresh_calls_self_lookup():
    """
    Проверяем, что обновление маршрутов
    выполняет поиск собственного NodeID.
    """

    from types import SimpleNamespace

    node = object.__new__(Node)

    node.local_node_label = "test-node"
    node._routing_refresh_lock = asyncio.Lock()

    node.identity = SimpleNamespace(
        node_id=b"\x01" * 32
    )

    node.config = SimpleNamespace(
        k_bucket_size=8
    )

    node.routing_table = SimpleNamespace(
        size=lambda: 0
    )

    node.lookup_node = AsyncMock(
        return_value=SimpleNamespace(
            rpc_count=3,
            iterations=2,
        )
    )

    await node.refresh_routing_table()

    node.lookup_node.assert_awaited_once_with(
        b"\x01" * 32,
        candidate_limit=8,
    )
