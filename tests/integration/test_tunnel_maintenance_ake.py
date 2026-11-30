import asyncio
import secrets

from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.models import TunnelState

from test_tunnel_build_ake import (
    tunnel_nodes,
    build_fixed_route,
    assert_all_active,
)

from test_app_messages_ake import (
    prepare_app_tunnel,
    install_app_handlers,
)


pytestmark = pytest.mark.asyncio


async def wait_until(predicate, timeout=30):

    async with asyncio.timeout(timeout):

        while not predicate():

            await asyncio.sleep(0.05)


async def pause_maintenance(nodes):
    """Останавливает фоновые проверки для точных тестов."""

    for node in nodes:

        task = node._tunnel_maintenance_task

        if task is not None:

            task.cancel()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

            node._tunnel_maintenance_task = None


async def prepare_tunnel(nodes):

    await pause_maintenance(nodes)

    return await build_fixed_route(nodes)


def trace_health(nodes, monkeypatch):

    transmissions = []

    for node in nodes:

        checker = node.tunnel_health_checker

        original = checker.send

        async def traced(
            contact,
            message_type,
            payload,
            *,
            original=original,
            node=node,
        ):

            if message_type == MessageType.TUNNEL_HEALTH_CHECK:

                transmissions.append(
                    (
                        node.identity.node_id,
                        contact.node_id,
                        dict(payload),
                    )
                )

            return await original(
                contact,
                message_type,
                payload,
            )

        monkeypatch.setattr(
            checker,
            "send",
            traced,
        )

    return transmissions


async def test_real_health_check(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    result = await nodes[0].check_tunnel_health(
        tunnel.tunnel_id
    )

    assert result is True

    assert_all_active(nodes, tunnel)


async def test_health_uses_entire_route(
    tunnel_nodes,
    monkeypatch,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    transmissions = trace_health(
        nodes,
        monkeypatch,
    )

    assert await nodes[0].check_tunnel_health(
        tunnel.tunnel_id
    )

    assert len(transmissions) == 4

    probe_ids = set()

    for index, transmission in enumerate(
        transmissions
    ):

        sender, recipient, payload = transmission

        assert sender == nodes[index].identity.node_id

        assert recipient == nodes[index + 1].identity.node_id

        assert payload["hop_index"] == index + 1

        assert payload["tunnel_id"] == tunnel.tunnel_id

        probe_ids.add(
            payload["probe_id"]
        )

    assert len(probe_ids) == 1


async def test_successful_maintenance(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    await nodes[0].maintain_tunnels()

    status = nodes[0].get_tunnel_health_status(
        tunnel.tunnel_id
    )

    assert status is not None

    assert status.successful_checks == 1

    assert status.failed_checks == 0

    assert status.consecutive_failures == 0

    assert_all_active(nodes, tunnel)


@pytest.mark.parametrize(
    "failed_index",
    [1, 2, 3],
    ids=[
        "relay_1",
        "relay_2",
        "relay_3",
    ],
)
async def test_relay_failure_detected(
    tunnel_nodes,
    failed_index,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    await nodes[failed_index].stop()

    result = await nodes[0].check_tunnel_health(
        tunnel.tunnel_id
    )

    assert result is False


@pytest.mark.parametrize(
    "failed_index",
    [1, 2, 3],
    ids=[
        "relay_1",
        "relay_2",
        "relay_3",
    ],
)
async def test_two_failures_degrade_tunnel(
    tunnel_nodes,
    failed_index,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    source = nodes[0]

    entry = source.tunnel_storage.require(
        tunnel.tunnel_id
    )

    await nodes[failed_index].stop()

    await source.maintain_tunnels()

    assert entry.state == TunnelState.ACTIVE

    status = source.get_tunnel_health_status(
        tunnel.tunnel_id
    )

    assert status.consecutive_failures == 1

    await source.maintain_tunnels()

    assert entry.state == TunnelState.DEGRADED

    status = source.get_tunnel_health_status(
        tunnel.tunnel_id
    )

    assert status.consecutive_failures == 2

    assert status.failed_checks == 2


async def test_destination_failure(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    await nodes[-1].stop()

    assert not await nodes[0].check_tunnel_health(
        tunnel.tunnel_id
    )


async def test_automatic_health_check(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    source = nodes[0]

    def checked():

        status = source.get_tunnel_health_status(
            tunnel.tunnel_id
        )

        return (
            status is not None
            and status.successful_checks >= 1
        )

    await wait_until(checked)

    assert_all_active(nodes, tunnel)


async def test_automatic_degradation(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    entry = nodes[0].tunnel_storage.require(
        tunnel.tunnel_id
    )

    await nodes[2].stop()

    await wait_until(
        lambda: entry.state == TunnelState.DEGRADED,
        timeout=40,
    )


async def test_real_network_close(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    entries = [
        node.tunnel_storage.require(
            tunnel.tunnel_id
        )
        for node in nodes
    ]

    result = await nodes[0].close_tunnel(
        tunnel.tunnel_id
    )

    assert result is True

    for node, entry in zip(nodes, entries):

        assert entry.state == TunnelState.DEAD

        assert node.tunnel_storage.get(
            tunnel.tunnel_id
        ) is None


async def test_close_degraded_tunnel(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    entry = nodes[0].tunnel_storage.require(
        tunnel.tunnel_id
    )

    entry.state_machine.mark_degraded()

    result = await nodes[0].close_tunnel(
        tunnel.tunnel_id
    )

    assert result is True

    for node in nodes:

        assert node.tunnel_storage.get(
            tunnel.tunnel_id
        ) is None


async def test_close_with_unavailable_relay(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    await nodes[2].stop()

    result = await nodes[0].close_tunnel(
        tunnel.tunnel_id
    )

    assert result is False

    assert nodes[0].tunnel_storage.get(
        tunnel.tunnel_id
    ) is None


async def test_expired_tunnel_cleanup(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    entries = [
        node.tunnel_storage.require(
            tunnel.tunnel_id
        )
        for node in nodes
    ]

    # Имитируем наступление момента истечения TTL,
    # не ожидая реальные 300 секунд.

    for node in nodes:

        node.tunnel_closer.cleanup_expired(
            now=tunnel.expires_at + 1
        )

        node.cleanup_tunnel_resources()

    for node, entry in zip(nodes, entries):

        assert entry.state == TunnelState.DEAD

        assert node.tunnel_storage.get(
            tunnel.tunnel_id
        ) is None


async def test_close_releases_e2e_sessions(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    await pause_maintenance(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    assert nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    assert nodes[-1].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    assert await nodes[0].close_tunnel(
        tunnel.tunnel_id
    )

    for node in nodes:

        node.cleanup_tunnel_resources()

        assert not node.is_tunnel_e2e_established(
            tunnel.tunnel_id
        )


async def test_close_releases_routes(tunnel_nodes):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    assert await nodes[0].close_tunnel(
        tunnel.tunnel_id
    )

    for node in nodes:

        node.cleanup_tunnel_resources()

    assert nodes[0].tunnel_manager.get_selected_route(
        tunnel.tunnel_id
    ) is None

    for node in nodes[1:]:

        assert node.tunnel_relay.get_ready_request(
            tunnel.tunnel_id
        ) is None


async def test_health_preserves_e2e_session(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    await pause_maintenance(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    source = nodes[0]

    destination = nodes[-1]

    for _ in range(3):

        assert await source.check_tunnel_health(
            tunnel.tunnel_id
        )

    assert source.is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    assert destination.is_tunnel_e2e_established(
        tunnel.tunnel_id
    )


async def test_health_preserves_app_delivery(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    await pause_maintenance(nodes)

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    assert await nodes[0].check_tunnel_health(
        tunnel.tunnel_id
    )

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"Message after health check",
    )

    handlers[-1].assert_awaited_once()


async def test_wrong_health_peer_rejected(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    response_type, response = (
        await nodes[0]._send_tunnel_rpc(
            nodes[2].local_contact,
            MessageType.TUNNEL_HEALTH_CHECK,
            {
                "tunnel_id": tunnel.tunnel_id,
                "probe_id": secrets.token_bytes(16),
                "hop_index": 2,
            },
        )
    )

    assert response_type == MessageType.TUNNEL_HEALTH_ACK

    assert response["accepted"] is False

    assert_all_active(nodes, tunnel)


async def test_wrong_health_hop_rejected(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    _, response = await nodes[0]._send_tunnel_rpc(
        nodes[1].local_contact,
        MessageType.TUNNEL_HEALTH_CHECK,
        {
            "tunnel_id": tunnel.tunnel_id,
            "probe_id": secrets.token_bytes(16),
            "hop_index": 3,
        },
    )

    assert response["accepted"] is False

    assert_all_active(nodes, tunnel)


async def test_wrong_close_peer_rejected(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    response_type, response = (
        await nodes[0]._send_tunnel_rpc(
            nodes[2].local_contact,
            MessageType.TUNNEL_CLOSE,
            {
                "tunnel_id": tunnel.tunnel_id,
                "hop_index": 2,
                "reason": "invalid_close",
            },
        )
    )

    assert response_type == MessageType.TUNNEL_CLOSE_ACK

    assert response["accepted"] is False

    assert_all_active(nodes, tunnel)


async def test_wrong_close_hop_rejected(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    tunnel = await prepare_tunnel(nodes)

    _, response = await nodes[0]._send_tunnel_rpc(
        nodes[1].local_contact,
        MessageType.TUNNEL_CLOSE,
        {
            "tunnel_id": tunnel.tunnel_id,
            "hop_index": 3,
            "reason": "invalid_close",
        },
    )

    assert response["accepted"] is False

    assert_all_active(nodes, tunnel)


async def test_stop_cancels_maintenance(tunnel_nodes):

    source = tunnel_nodes[0]

    task = source._tunnel_maintenance_task

    assert task is not None

    assert not task.done()

    await source.stop()

    assert task.done()

    assert source._tunnel_maintenance_task is None