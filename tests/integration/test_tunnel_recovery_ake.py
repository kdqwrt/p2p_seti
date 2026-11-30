import asyncio
import logging

import pytest
import pytest_asyncio

from p2p.node.node import Node

from p2p.tunnel.models import TunnelState

from p2p.tunnel.app_storage import MessageStatus

from p2p.tunnel.app_manager import (
    ApplicationAckTimeout,
)

from p2p.tunnel.data_plane import (
    TunnelDataError,
)

from test_tunnel_build_ake import (
    get_free_ports,
    make_config,
    connect_nodes,
    wait_verifications,
)

from test_app_messages_ake import (
    install_app_handlers,
    prepare_app_tunnel,
)


pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def recovery_nodes(tmp_path):
    """Шесть настоящих узлов с AKE."""

    ports = get_free_ports(6)

    nodes = [
        Node(
            make_config(
                tmp_path,
                f"recovery_node_{index + 1}",
                port,
            )
        )
        for index, port in enumerate(ports)
    ]

    started = []

    try:

        for node in nodes:

            await node.start()

            started.append(node)

        # Формируем кольцевую топологию.
        for index in range(len(nodes)):
            await connect_nodes(
                nodes[index],
                nodes[(index + 1) % len(nodes)],
            )

        # Добавляем дополнительные связи,
        # чтобы отказ одного узла не разрывал сеть.
        for index in range(len(nodes)):
            await connect_nodes(
                nodes[index],
                nodes[(index + 2) % len(nodes)],
            )

        await wait_verifications(nodes)

        yield nodes

    finally:

        await asyncio.gather(
            *(node.stop() for node in started),
            return_exceptions=True,
        )


async def wait_until(
    condition,
    *,
    timeout=60.0,
    interval=0.1,
):
    """Ожидает выполнения условия."""

    async with asyncio.timeout(timeout):

        while not condition():

            await asyncio.sleep(interval)


async def wait_replacement(
    source,
    old_tunnel_id,
):
    """Ожидает автоматического восстановления."""

    await wait_until(
        lambda: (
            source.resolve_tunnel_id(
                old_tunnel_id
            ) != old_tunnel_id

            and not source.is_tunnel_recovering(
                old_tunnel_id
            )

            and source.get_active_replacement(
                old_tunnel_id
            ) is not None
        )
    )

    new_id = source.resolve_tunnel_id(
        old_tunnel_id
    )

    return source.tunnel_storage.require(
        new_id
    )


# 1. Автоматическое восстановление
# после отключения любого ретранслятора.

@pytest.mark.parametrize(
    "failed_index",
    [1, 2, 3],
    ids=[
        "first_relay",
        "middle_relay",
        "last_relay",
    ],
)
async def test_automatic_recovery(
    recovery_nodes,
    failed_index,
    caplog,
):

    nodes = recovery_nodes

    source = nodes[0]
    destination = nodes[4]

    failed_node = nodes[failed_index]
    failed_id = failed_node.identity.node_id

    reserve_id = nodes[5].identity.node_id

    handlers = install_app_handlers(nodes)

    old_tunnel = await prepare_app_tunnel(
        nodes[:5]
    )

    old_id = old_tunnel.tunnel_id

    old_session = (
        source.e2e_sessions.get_session(
            old_id
        )
    )

    caplog.set_level(logging.INFO)

    # Проверяем исходный маршрут.
    await source.send_app_message(
        old_id,
        b"before-failure",
    )

    assert handlers[4].await_count == 1

    # Реальное отключение узла.
    await failed_node.stop()

    # Не вызываем recovery вручную.
    # Ожидаем штатного цикла обслуживания.
    replacement = await wait_replacement(
        source,
        old_id,
    )

    new_id = replacement.tunnel_id

    assert new_id != old_id

    assert replacement.state == TunnelState.ACTIVE

    assert replacement.tunnel.route.relay_count == 3

    assert replacement.tunnel.route.hop_count == 4

    assert failed_id not in (
        replacement.tunnel.route.nodes
    )

    assert reserve_id in (
        replacement.tunnel.route.relay_node_ids
    )

    assert replacement.tunnel.route.destination_node_id == (
        destination.identity.node_id
    )

    # Проверяем новую E2E-сессию.
    new_session = (
        source.e2e_sessions.get_session(
            new_id
        )
    )

    assert new_session is not old_session

    assert new_session.tunnel_id == new_id

    assert source.is_tunnel_e2e_established(
        new_id
    )

    assert destination.is_tunnel_e2e_established(
        new_id
    )

    # Старый TunnelID должен автоматически
    # перенаправляться на новый маршрут.
    ack = await source.send_app_message(
        old_id,
        b"after-recovery",
    )

    assert ack["sender_node_id"] == (
        destination.identity.node_id
    )

    assert handlers[4].await_count == 2

    assert handlers[4].await_args.args[1]["content"] == (
        b"after-recovery"
    )

    # Проверяем отсутствие доставки на relay.
    for index in (1, 2, 3, 5):

        handlers[index].assert_not_awaited()

    assert source.tunnel_storage.get(
        old_id
    ) is None

    assert (
        "event=tunnel_switch_completed"
        in caplog.text
    )


# 2. Автоматическая повторная отправка
# сообщения после отказа маршрута.

async def test_unconfirmed_message_recovered(
    recovery_nodes,
):

    nodes = recovery_nodes

    source = nodes[0]
    destination = nodes[4]

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(
        nodes[:5]
    )

    old_id = tunnel.tunnel_id

    message_id = b"\xa1" * 16

    content = b"message-requiring-recovery"

    await nodes[2].stop()

    # Первая отправка должна завершиться ошибкой.
    with pytest.raises(
        (
            TunnelDataError,
            ApplicationAckTimeout,
        )
    ):

        await source.send_app_message(
            old_id,
            content,
            message_id=message_id,
        )

    # Проверяем сохранение сообщения.
    record = source.app_storage.get(
        source.identity.node_id,
        message_id,
    )

    assert record is not None

    assert record.status == (
        MessageStatus.UNCONFIRMED
    )

    assert record.content == content

    original_timestamp = record.timestamp_ms

    replacement = await wait_replacement(
        source,
        old_id,
    )

    # Ожидаем получения прикладного ACK.
    await wait_until(
        lambda: (
            source.app_storage.get(
                source.identity.node_id,
                message_id,
            ).status == MessageStatus.DELIVERED
        )
    )

    assert replacement.tunnel_id != old_id

    delivered = source.app_storage.get(
        source.identity.node_id,
        message_id,
    )

    assert delivered.message_id == message_id

    assert delivered.timestamp_ms == (
        original_timestamp
    )

    assert delivered.content == content

    received = destination.app_storage.get(
        source.identity.node_id,
        message_id,
    )

    assert received is not None

    assert received.status == MessageStatus.RECEIVED

    assert received.content == content

    assert received.timestamp_ms == (
        original_timestamp
    )

    handlers[4].assert_awaited_once()

    assert source.app_manager.pending_count == 0


# 3. Недостаточно доступных ретрансляторов.

async def test_recovery_without_reserve(
    recovery_nodes,
):

    nodes = recovery_nodes

    source = nodes[0]

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(
        nodes[:5]
    )

    old_id = tunnel.tunnel_id

    # Отключаем основной и резервный узлы.
    await nodes[2].stop()

    await nodes[5].stop()

    def attempts_exhausted():

        status = source.get_tunnel_recovery_status(
            old_id
        )

        return (
            status is not None
            and status.exhausted
        )

    await wait_until(
        attempts_exhausted,
        timeout=120.0,
    )

    status = source.get_tunnel_recovery_status(
        old_id
    )

    assert status.attempts == (
        source.config.tunnel_rebuild_attempts
    )

    assert status.exhausted

    assert source.resolve_tunnel_id(
        old_id
    ) == old_id

    assert source.get_active_replacement(
        old_id
    ) is None

    assert not source.is_tunnel_recovering(
        old_id
    )

    entry = source.tunnel_storage.require(
        old_id
    )

    assert entry.state == TunnelState.DEGRADED