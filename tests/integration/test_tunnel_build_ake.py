import asyncio
import logging
import socket

import pytest
import pytest_asyncio

from p2p.config import NodeConfig
from p2p.node.node import Node

from p2p.protocol.constants import MessageType

from p2p.tunnel.models import (
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.storage import TunnelRole

from p2p.tunnel.route_selector import SelectedRoute

from p2p.tunnel.manager import (
    TunnelBuildError,
    TunnelManagerError,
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


def make_config(
    tmp_path,
    name,
    port,
    *,
    transport_mode="ake",
):
    config = NodeConfig(
        node_state_dir=str(tmp_path / name),
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=[],

        node_id_bits=256,
        k_bucket_size=4,
        alpha=3,

        connect_timeout_ms=2000,
        read_timeout_ms=5000,
        ping_timeout_ms=3000,

        max_frame_payload=65536,
        protocol_version=1,

        log_level="INFO",
        log_file=str(tmp_path / f"{name}.log"),

        transport_mode=transport_mode,
        tls_peers=[],

        ake_max_packet=65536,
        ake_max_message=60000,
        ake_handshake_timeout_ms=5000,

        tunnel_relay_count=3,
        tunnel_max_hops=8,
        tunnel_ttl_seconds=300,

        tunnel_pool_size=3,

        tunnel_build_timeout_ms=15000,
        tunnel_ack_timeout_ms=5000,

        tunnel_health_check_interval_ms=5000,
        tunnel_failure_threshold=2,
        tunnel_rebuild_attempts=3,
    )

    config.validate()

    return config


@pytest_asyncio.fixture
async def tunnel_nodes(tmp_path):
    ports = get_free_ports(5)

    nodes = [
        Node(
            make_config(
                tmp_path,
                f"tunnel_node_{index + 1}",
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

        yield nodes

    finally:
        await asyncio.gather(
            *(node.stop() for node in started)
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


async def connect_chain(nodes):
    """Формирует начальную цепочку контактов."""

    for source, destination in zip(
        nodes,
        nodes[1:],
    ):
        await connect_nodes(
            source,
            destination,
        )

    await wait_verifications(nodes)


def make_selected_route(nodes):
    """Создаёт заранее известный маршрут для RPC-тестов."""

    contacts = tuple(
        node.local_contact
        for node in nodes
    )

    route = TunnelRoute(
        source_node_id=contacts[0].node_id,

        relay_node_ids=tuple(
            contact.node_id
            for contact in contacts[1:-1]
        ),

        destination_node_id=contacts[-1].node_id,

        max_hops=8,
    )

    return SelectedRoute(
        route=route,
        contacts=contacts,
    )


async def build_fixed_route(nodes):
    source = nodes[0]

    selected = make_selected_route(nodes)

    return await source.tunnel_manager.build_selected_route(
        selected
    )


def assert_all_active(nodes, tunnel):
    """Проверяет состояние на каждом участнике."""

    assert tunnel.state == TunnelState.ACTIVE

    assert tunnel.route.relay_count == 3
    assert tunnel.route.hop_count == 4

    assert len(set(tunnel.route.nodes)) == 5

    for node in nodes:
        entry = node.tunnel_storage.require(
            tunnel.tunnel_id
        )

        assert entry.is_active

        assert entry.state == TunnelState.ACTIVE

        assert entry.tunnel.route.nodes == (
            tunnel.route.nodes
        )

        assert entry.tunnel.tunnel_id == (
            tunnel.tunnel_id
        )

        assert not entry.state_machine.pending_confirmations


# 1. Запуск пяти настоящих AKE-узлов.

@pytest.mark.asyncio
async def test_five_ake_tunnel_nodes(tunnel_nodes):
    assert len(tunnel_nodes) == 5

    assert len({
        node.identity.node_id
        for node in tunnel_nodes
    }) == 5

    assert len({
        node.local_contact.port
        for node in tunnel_nodes
    }) == 5

    for node in tunnel_nodes:
        assert node.ake_enabled

        assert node.tunnel_manager is not None
        assert node.tunnel_relay is not None

        assert node.tunnel_manager.storage is (
            node.tunnel_storage
        )

        assert node.tunnel_relay.storage is (
            node.tunnel_storage
        )

        assert len(node.tunnel_storage) == 0


# 2. Построение по заданному маршруту через TCP/AKE.

@pytest.mark.asyncio
async def test_build_tunnel_over_real_ake(
    tunnel_nodes,
    caplog,
):
    with caplog.at_level(logging.INFO):
        tunnel = await build_fixed_route(
            tunnel_nodes
        )

    assert_all_active(
        tunnel_nodes,
        tunnel,
    )

    assert (
        "event=ake_peer_authenticated"
        in caplog.text
    )

    assert (
        "event=tls_peer_authenticated"
        not in caplog.text
    )

    assert (
        "event=tunnel_source_activated"
        in caplog.text
    )


# 3. Проверка реальных переходов BUILD и COMMIT.

@pytest.mark.asyncio
async def test_build_and_commit_use_all_hops(
    tunnel_nodes,
    caplog,
):
    caplog.clear()

    with caplog.at_level(logging.INFO):
        tunnel = await build_fixed_route(
            tunnel_nodes
        )

    tunnel_id = tunnel.tunnel_id.hex()

    sent_logs = [
        record.getMessage()
        for record in caplog.records
        if (
            record.name == "p2p.node.node"
            and "event=tunnel_rpc_sent"
            in record.getMessage()
            and f"tunnel_id={tunnel_id}"
            in record.getMessage()
        )
    ]

    for message_type in (
        MessageType.TUNNEL_BUILD,
        MessageType.TUNNEL_COMMIT,
    ):
        phase_logs = [
            message
            for message in sent_logs
            if f"message_type={message_type.name} "
            in message
        ]

        assert len(phase_logs) == 4

        for source, destination in zip(
            tunnel_nodes,
            tunnel_nodes[1:],
        ):
            assert any(
                (
                    f"local_node={source.local_node_label} "
                    in message
                )
                and (
                    "peer_node_id="
                    f"{destination.identity.node_id.hex()}"
                    in message
                )
                for message in phase_logs
            )

    assert len(sent_logs) == 8

    source = tunnel_nodes[0]
    destination = tunnel_nodes[-1]

    # Прямой отправки BUILD/COMMIT получателю нет.
    assert not any(
        (
            f"local_node={source.local_node_label} "
            in message
        )
        and (
            "peer_node_id="
            f"{destination.identity.node_id.hex()}"
            in message
        )
        for message in sent_logs
    )


# 4. Проверка локальных ролей.

@pytest.mark.asyncio
async def test_tunnel_participant_roles(tunnel_nodes):
    tunnel = await build_fixed_route(
        tunnel_nodes
    )

    entries = [
        node.tunnel_storage.require(
            tunnel.tunnel_id
        )
        for node in tunnel_nodes
    ]

    assert entries[0].role == TunnelRole.SOURCE

    for entry in entries[1:-1]:
        assert entry.role == TunnelRole.RELAY

    assert entries[-1].role == TunnelRole.DESTINATION

    assert [
        entry.hop_index
        for entry in entries
    ] == [0, 1, 2, 3, 4]

    for index, entry in enumerate(entries):
        expected_previous = (
            None
            if index == 0
            else tunnel_nodes[index - 1].identity.node_id
        )

        expected_next = (
            None
            if index == 4
            else tunnel_nodes[index + 1].identity.node_id
        )

        assert entry.previous_hop == expected_previous
        assert entry.next_hop == expected_next


# 5. Поиск маршрута через настоящую DHT.

@pytest.mark.asyncio
async def test_tunnel_route_discovery_via_dht(
    tunnel_nodes,
    caplog,
):
    await connect_chain(tunnel_nodes)

    source = tunnel_nodes[0]
    destination = tunnel_nodes[-1]

    destination_id = destination.identity.node_id

    # Получатель изначально отсутствует в таблице
    # маршрутизации отправителя.
    assert source.routing_table.get_contact(
        destination_id
    ) is None

    caplog.clear()

    with caplog.at_level(logging.INFO):
        selected = await source.select_tunnel_route(
            destination_id
        )

    assert selected.source.node_id == (
        source.identity.node_id
    )

    assert selected.destination.node_id == (
        destination_id
    )

    assert selected.route.relay_count == 3
    assert selected.route.hop_count == 4

    expected_relays = {
        node.identity.node_id
        for node in tunnel_nodes[1:-1]
    }

    assert set(
        selected.route.relay_node_ids
    ) == expected_relays

    assert (
        "event=tunnel_discovery_completed"
        in caplog.text
    )

    assert (
        "event=tunnel_route_selected"
        in caplog.text
    )


# 6. Полный цикл: DHT -> BUILD -> COMMIT -> ACTIVE.

@pytest.mark.asyncio
async def test_build_tunnel_using_dht(
    tunnel_nodes,
    caplog,
):
    await connect_chain(tunnel_nodes)

    source = tunnel_nodes[0]
    destination = tunnel_nodes[-1]

    assert source.routing_table.get_contact(
        destination.identity.node_id
    ) is None

    caplog.clear()

    with caplog.at_level(logging.INFO):
        tunnel = await source.build_tunnel(
            destination.identity.node_id
        )

    assert_all_active(
        tunnel_nodes,
        tunnel,
    )

    assert tunnel.route.source_node_id == (
        source.identity.node_id
    )

    assert tunnel.route.destination_node_id == (
        destination.identity.node_id
    )

    assert (
        "event=tunnel_route_selected"
        in caplog.text
    )

    assert (
        "event=tunnel_source_activated"
        in caplog.text
    )


# 7. Недоступный первый ретранслятор.

@pytest.mark.asyncio
async def test_build_fails_when_first_relay_stops(
    tunnel_nodes,
):
    source = tunnel_nodes[0]
    failed_relay = tunnel_nodes[1]

    selected = make_selected_route(
        tunnel_nodes
    )

    await failed_relay.stop()

    with pytest.raises(TunnelBuildError) as exc:
        await source.tunnel_manager.build_selected_route(
            selected
        )

    assert exc.value.code == "RELAY_UNAVAILABLE"

    assert exc.value.failed_node_id == (
        failed_relay.identity.node_id
    )

    assert len(source.tunnel_storage) == 0

    assert not source.tunnel_manager.get_active_tunnels(
        tunnel_nodes[-1].identity.node_id
    )


# 8. Недоступный промежуточный ретранслятор.

@pytest.mark.asyncio
async def test_build_fails_when_middle_relay_stops(
    tunnel_nodes,
):
    source = tunnel_nodes[0]
    failed_relay = tunnel_nodes[2]

    selected = make_selected_route(
        tunnel_nodes
    )

    await failed_relay.stop()

    with pytest.raises(TunnelBuildError) as exc:
        await source.tunnel_manager.build_selected_route(
            selected
        )

    assert exc.value.code == "RELAY_UNAVAILABLE"

    assert exc.value.failed_node_id == (
        failed_relay.identity.node_id
    )

    for node in tunnel_nodes:
        assert len(node.tunnel_storage) == 0


# 9. Недоступный получатель.

@pytest.mark.asyncio
async def test_build_fails_when_destination_stops(
    tunnel_nodes,
):
    source = tunnel_nodes[0]
    destination = tunnel_nodes[-1]

    selected = make_selected_route(
        tunnel_nodes
    )

    await destination.stop()

    with pytest.raises(TunnelBuildError) as exc:
        await source.tunnel_manager.build_selected_route(
            selected
        )

    assert exc.value.code == "RELAY_UNAVAILABLE"

    assert exc.value.failed_node_id == (
        destination.identity.node_id
    )

    for node in tunnel_nodes:
        assert len(node.tunnel_storage) == 0


# 10. Создание трёх независимых туннелей.

@pytest.mark.asyncio
async def test_three_independent_ake_tunnels(
    tunnel_nodes,
):
    source = tunnel_nodes[0]
    destination = tunnel_nodes[-1]

    selected = make_selected_route(
        tunnel_nodes
    )

    tunnels = []

    for _ in range(3):
        tunnel = await (
            source.tunnel_manager.build_selected_route(
                selected
            )
        )

        tunnels.append(tunnel)

    assert len({
        tunnel.tunnel_id
        for tunnel in tunnels
    }) == 3

    active = source.tunnel_manager.get_active_tunnels(
        destination.identity.node_id
    )

    assert len(active) == 3

    for node in tunnel_nodes:
        assert len(node.tunnel_storage) == 3

    for tunnel in tunnels:
        assert_all_active(
            tunnel_nodes,
            tunnel,
        )


# 11. Проверка подписанных подтверждений.

@pytest.mark.asyncio
async def test_all_participants_confirmed(
    tunnel_nodes,
):
    tunnel = await build_fixed_route(
        tunnel_nodes
    )

    expected = frozenset(
        node.identity.node_id
        for node in tunnel_nodes[1:]
    )

    for node in tunnel_nodes:
        entry = node.tunnel_storage.require(
            tunnel.tunnel_id
        )

        assert (
            entry.state_machine.confirmed_nodes
            == expected
        )

        assert not (
            entry.state_machine.pending_confirmations
        )


# 12. Отправитель активируется последним.

@pytest.mark.asyncio
async def test_source_activates_after_relays(
    tunnel_nodes,
    caplog,
):
    caplog.clear()

    with caplog.at_level(logging.INFO):
        tunnel = await build_fixed_route(
            tunnel_nodes
        )

    tunnel_id = tunnel.tunnel_id.hex()

    activation_logs = [
        record.getMessage()
        for record in caplog.records
        if (
            f"tunnel_id={tunnel_id}"
            in record.getMessage()
            and (
                "event=tunnel_activated "
                in record.getMessage()
                or
                "event=tunnel_source_activated "
                in record.getMessage()
            )
        )
    ]

    assert len(activation_logs) == 5

    assert (
        "event=tunnel_source_activated"
        in activation_logs[-1]
    )


# 13. Построение без AKE запрещено.

@pytest.mark.asyncio
async def test_tcp_node_cannot_build_tunnel(
    tmp_path,
):
    port = get_free_ports(1)[0]

    node = Node(
        make_config(
            tmp_path,
            "plain_tcp_node",
            port,
            transport_mode="tcp",
        )
    )

    try:
        await node.start()

        assert not node.ake_enabled

        assert node.tunnel_manager is None
        assert node.tunnel_relay is None

        with pytest.raises(
            TunnelManagerError,
            match="AKE",
        ):
            await node.build_tunnel(
                b"x" * 32
            )

        assert len(node.tunnel_storage) == 0

    finally:
        await node.stop()
