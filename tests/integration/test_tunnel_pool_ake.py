import asyncio

import pytest
import pytest_asyncio

from p2p.node.node import Node
from p2p.tunnel.models import TunnelState

from test_tunnel_build_ake import (
    get_free_ports,
    make_config,
    connect_nodes,
    wait_verifications,
)
from p2p.tunnel.app_storage import MessageStatus
from test_tunnel_recovery_ake import wait_until
from test_app_messages_ake import install_app_handlers


pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def pool_nodes(tmp_path):
    """Девять настоящих узлов с AKE."""

    ports = get_free_ports(9)

    nodes = [
        Node(
            make_config(
                tmp_path,
                f"pool_node_{index + 1}",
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

        # Кольцевая топология.
        for index in range(len(nodes)):
            await connect_nodes(
                nodes[index],
                nodes[(index + 1) % len(nodes)],
            )

        # Дополнительные связи.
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


async def prepare_pool(nodes):
    """Регистрирует получателя и ожидает заполнения пула."""

    source = nodes[0]
    destination = nodes[-1]

    destination_id = destination.identity.node_id

    source.register_tunnel_pool(destination_id)

    await wait_until(
        lambda: (
            source.get_tunnel_pool_status(
                destination_id
            ).is_ready

            and not source.is_tunnel_pool_refilling(
                destination_id
            )
        ),
        timeout=120.0,
    )

    return source.get_tunnel_pool_status(
        destination_id
    )


# 1. Автоматическое построение трёх туннелей.

async def test_pool_automatic_creation(pool_nodes):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    status = await prepare_pool(nodes)

    assert status.target_size == 3
    assert status.active_count == 3
    assert status.is_ready
    assert status.is_available
    assert status.missing_count == 0

    assert len(set(status.active_tunnel_ids)) == 3

    assert status.primary_tunnel_id is not None
    assert len(status.standby_tunnel_ids) == 2

    for tunnel_id in status.active_tunnel_ids:

        entry = source.tunnel_storage.require(
            tunnel_id
        )

        assert entry.state == TunnelState.ACTIVE

        route = entry.tunnel.route

        assert route.source_node_id == (
            source.identity.node_id
        )

        assert route.destination_node_id == (
            destination.identity.node_id
        )

        assert route.relay_count == 3
        assert route.hop_count == 4

        assert len(set(route.nodes)) == 5


# 2. Независимые E2E-сессии.

async def test_pool_independent_e2e_sessions(pool_nodes):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    status = await prepare_pool(nodes)

    source_sessions = []
    destination_sessions = []

    for tunnel_id in status.active_tunnel_ids:

        assert source.is_tunnel_e2e_established(
            tunnel_id
        )

        assert destination.is_tunnel_e2e_established(
            tunnel_id
        )

        source_session = (
            source.e2e_sessions.get_session(
                tunnel_id
            )
        )

        destination_session = (
            destination.e2e_sessions.get_session(
                tunnel_id
            )
        )

        assert not source_session.closed
        assert not destination_session.closed

        source_sessions.append(source_session)
        destination_sessions.append(
            destination_session
        )

        # Промежуточные узлы не имеют
        # сквозных криптографических сессий.
        for relay in nodes[1:-1]:

            assert not relay.is_tunnel_e2e_established(
                tunnel_id
            )

    assert len({
        id(session)
        for session in source_sessions
    }) == 3

    assert len({
        id(session)
        for session in destination_sessions
    }) == 3


# 3. Передача сообщения через пул.

async def test_pool_message_delivery(pool_nodes):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    destination_id = destination.identity.node_id

    handlers = install_app_handlers(nodes)

    status = await prepare_pool(nodes)

    content = b"Message through secure tunnel pool"

    message_id = b"\xb1" * 16

    ack = await source.send_pool_message(
        destination_id,
        content,
        message_id=message_id,
    )

    assert ack["message_id"] == message_id

    assert ack["sender_node_id"] == destination_id

    assert ack["recipient_node_id"] == (
        source.identity.node_id
    )

    assert handlers[-1].await_count == 1

    delivered = handlers[-1].await_args.args[1]

    assert delivered["content"] == content
    assert delivered["message_id"] == message_id

    for handler in handlers[1:-1]:
        assert handler.await_count == 0

    current_status = source.get_tunnel_pool_status(
        destination_id
    )

    assert current_status.primary_tunnel_id == (
        status.primary_tunnel_id
    )


# 4. Передача через каждый туннель пула.

async def test_all_pool_tunnels_transfer_messages(
    pool_nodes,
):

    nodes = pool_nodes

    source = nodes[0]

    handlers = install_app_handlers(nodes)

    status = await prepare_pool(nodes)

    for index, tunnel_id in enumerate(
        status.active_tunnel_ids
    ):

        content = f"Pool tunnel {index}".encode()

        message_id = bytes([index + 1]) * 16

        ack = await source.send_app_message(
            tunnel_id,
            content,
            message_id=message_id,
        )

        assert ack["message_id"] == message_id

    assert handlers[-1].await_count == 3

    for handler in handlers[1:-1]:
        assert handler.await_count == 0


# 5. Автоматическое пополнение после закрытия туннеля.

async def test_pool_automatic_refill(pool_nodes):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    destination_id = destination.identity.node_id

    initial = await prepare_pool(nodes)

    old_ids = set(initial.active_tunnel_ids)

    closed_id = initial.standby_tunnel_ids[0]

    await source.close_tunnel(
        closed_id,
        reason="pool_refill_test",
    )

    await wait_until(
        lambda: (
            source.get_tunnel_pool_status(
                destination_id
            ).is_ready

            and closed_id not in
            source.get_tunnel_pool_status(
                destination_id
            ).active_tunnel_ids

            and not source.is_tunnel_pool_refilling(
                destination_id
            )
        ),
        timeout=120.0,
    )

    current = source.get_tunnel_pool_status(
        destination_id
    )

    current_ids = set(current.active_tunnel_ids)

    assert current.active_count == 3

    assert closed_id not in current_ids

    # Два прежних туннеля сохранены.
    assert len(old_ids & current_ids) == 2

    # Создан один новый туннель.
    assert len(current_ids - old_ids) == 1

    new_id = next(iter(current_ids - old_ids))

    assert source.is_tunnel_e2e_established(
        new_id
    )

    assert destination.is_tunnel_e2e_established(
        new_id
    )


# 6. Переключение основного туннеля на готовый резерв.

async def test_pool_primary_switch_to_standby(
    pool_nodes,
):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    destination_id = destination.identity.node_id

    handlers = install_app_handlers(nodes)

    initial = await prepare_pool(nodes)

    old_primary = initial.primary_tunnel_id

    standby_ids = set(initial.standby_tunnel_ids)

    await source.close_tunnel(
        old_primary,
        reason="primary_switch_test",
    )

    new_primary = source.select_pool_tunnel(
        destination_id
    )

    assert new_primary is not None
    assert new_primary != old_primary

    # Используется уже построенный резерв,
    # а не новый туннель.
    assert new_primary in standby_ids

    message_id = b"\xb2" * 16

    ack = await source.send_pool_message(
        destination_id,
        b"Message after primary switch",
        message_id=message_id,
    )

    assert ack["message_id"] == message_id

    assert handlers[-1].await_count == 1

    for handler in handlers[1:-1]:
        assert handler.await_count == 0

def find_primary_failure_candidate(nodes, status):

    source = nodes[0]

    primary = source.tunnel_storage.require(
        status.primary_tunnel_id
    )

    primary_relays = (
        primary.tunnel.route.relay_node_ids
    )

    for relay_id in primary_relays:

        surviving_ids = set()

        for tunnel_id in status.standby_tunnel_ids:

            entry = source.tunnel_storage.require(
                tunnel_id
            )

            if relay_id not in (
                entry.tunnel.route.relay_node_ids
            ):
                surviving_ids.add(tunnel_id)

        if surviving_ids:

            failed_node = next(
                node for node in nodes
                if node.identity.node_id == relay_id
            )

            return failed_node, surviving_ids

    pytest.fail(
        "No standby route survives primary relay failure"
    )

async def test_pool_failover_after_relay_failure(
    pool_nodes,
):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    destination_id = destination.identity.node_id

    handlers = install_app_handlers(nodes)

    initial = await prepare_pool(nodes)

    old_primary = initial.primary_tunnel_id

    failed_node, surviving_ids = (
        find_primary_failure_candidate(
            nodes,
            initial,
        )
    )

    # Проверяем передачу до аварии.
    await source.send_pool_message(
        destination_id,
        b"Before relay failure",
        message_id=b"\xc1" * 16,
    )

    # Физически останавливаем узел.
    await failed_node.stop()

    # Отправляем сообщение после аварии.
    message_id = b"\xc2" * 16

    ack = await source.send_pool_message(
        destination_id,
        b"After relay failure",
        message_id=message_id,
    )

    assert ack["message_id"] == message_id

    current = source.get_tunnel_pool_status(
        destination_id
    )

    assert current.primary_tunnel_id != old_primary

    assert current.primary_tunnel_id in surviving_ids

    assert handlers[-1].await_count == 2

    delivered = handlers[-1].await_args.args[1]

    assert delivered["message_id"] == message_id

    assert delivered["content"] == (
        b"After relay failure"
    )

    for handler in handlers[1:-1]:
        assert handler.await_count == 0

async def test_pool_refill_after_relay_failure(
    pool_nodes,
):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    destination_id = destination.identity.node_id

    initial = await prepare_pool(nodes)

    old_ids = set(initial.active_tunnel_ids)

    failed_node, surviving_ids = (
        find_primary_failure_candidate(
            nodes,
            initial,
        )
    )

    failed_node_id = failed_node.identity.node_id

    affected_ids = set()

    for tunnel_id in old_ids:

        entry = source.tunnel_storage.require(
            tunnel_id
        )

        if failed_node_id in (
            entry.tunnel.route.relay_node_ids
        ):
            affected_ids.add(tunnel_id)

    assert affected_ids

    await failed_node.stop()

    def pool_restored():

        status = source.get_tunnel_pool_status(
            destination_id
        )

        current_ids = set(
            status.active_tunnel_ids
        )

        return (
            status.is_ready
            and not affected_ids.intersection(
                current_ids
            )
            and not source.is_tunnel_pool_refilling(
                destination_id
            )
        )

    await wait_until(
        pool_restored,
        timeout=180.0,
    )

    current = source.get_tunnel_pool_status(
        destination_id
    )

    current_ids = set(current.active_tunnel_ids)

    assert current.active_count == 3

    assert surviving_ids.issubset(current_ids)

    assert current_ids - old_ids

    assert not affected_ids.intersection(
        current_ids
    )

    for tunnel_id in current_ids:

        entry = source.tunnel_storage.require(
            tunnel_id
        )

        assert entry.state == TunnelState.ACTIVE

        assert entry.tunnel.route.relay_count == 3

        assert failed_node_id not in (
            entry.tunnel.route.relay_node_ids
        )

        assert source.is_tunnel_e2e_established(
            tunnel_id
        )

        assert destination.is_tunnel_e2e_established(
            tunnel_id
        )

async def test_pool_failover_message_deduplication(
    pool_nodes,
):

    nodes = pool_nodes

    source = nodes[0]
    destination = nodes[-1]

    destination_id = destination.identity.node_id

    handlers = install_app_handlers(nodes)

    initial = await prepare_pool(nodes)

    failed_node, _ = (
        find_primary_failure_candidate(
            nodes,
            initial,
        )
    )

    message_id = b"\xc3" * 16

    content = b"Deduplicated pool message"

    first_ack = await source.send_pool_message(
        destination_id,
        content,
        message_id=message_id,
    )

    assert first_ack["message_id"] == message_id

    assert handlers[-1].await_count == 1

    await failed_node.stop()

    # Повторяем отправку того же сообщения
    # с сохранением исходного идентификатора.
    second_ack = await source.send_pool_message(
        destination_id,
        content,
        message_id=message_id,
    )

    assert second_ack["message_id"] == message_id

    # Получатель не должен повторно
    # обрабатывать уже доставленное сообщение.
    assert handlers[-1].await_count == 1

    outgoing = source.app_storage.get(
        source.identity.node_id,
        message_id,
    )

    incoming = destination.app_storage.get(
        source.identity.node_id,
        message_id,
    )

    assert outgoing is not None
    assert incoming is not None

    assert outgoing.message_id == incoming.message_id

    assert outgoing.content == incoming.content

    assert outgoing.timestamp_ms == (
        incoming.timestamp_ms
    )

    assert outgoing.status == MessageStatus.DELIVERED
    assert incoming.status == MessageStatus.RECEIVED