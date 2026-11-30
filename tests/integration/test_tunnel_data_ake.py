
import secrets

from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.data_plane import TunnelDataError

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
)

from p2p.tunnel.models import TunnelState

from test_tunnel_build_ake import (
    tunnel_nodes,
    build_fixed_route,
    assert_all_active,
)


def install_handlers(nodes):
    handlers = []

    for node in nodes:
        handler = AsyncMock(return_value=True)

        node.set_tunnel_delivery_handler(handler)

        handlers.append(handler)

    return handlers


def trace_transmissions(nodes, monkeypatch):
    transmissions = []

    def make_wrapper(node, original):
        async def send(contact, message_type, payload):
            if message_type == MessageType.TUNNEL_DATA:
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

        return send

    for node in nodes:
        plane = node.tunnel_data_plane

        monkeypatch.setattr(
            plane,
            "send",
            make_wrapper(node, plane.send),
        )

    return transmissions


@pytest.mark.asyncio
async def test_real_forward_delivery(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    assert_all_active(nodes, tunnel)

    handlers = install_handlers(nodes)

    content = b"forward-test-payload"

    packet_id = await nodes[0].send_tunnel_data(
        tunnel.tunnel_id,
        content,
    )

    assert len(packet_id) == 16

    handlers[4].assert_awaited_once()

    entry, payload = handlers[4].await_args.args

    assert entry.tunnel_id == tunnel.tunnel_id
    assert payload["packet_id"] == packet_id
    assert payload["ciphertext"] == content
    assert payload["direction"] == FORWARD
    assert payload["hop_index"] == 4


@pytest.mark.asyncio
async def test_real_backward_delivery(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    content = b"backward-test-payload"

    packet_id = await nodes[4].send_tunnel_data(
        tunnel.tunnel_id,
        content,
        direction=BACKWARD,
    )

    handlers[0].assert_awaited_once()

    entry, payload = handlers[0].await_args.args

    assert entry.tunnel_id == tunnel.tunnel_id
    assert payload["packet_id"] == packet_id
    assert payload["ciphertext"] == content
    assert payload["direction"] == BACKWARD
    assert payload["hop_index"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "direction",
    [FORWARD, BACKWARD],
)
async def test_real_exact_route(
    tunnel_nodes,
    monkeypatch,
    direction,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    install_handlers(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    ordered_nodes = (
        nodes
        if direction == FORWARD
        else list(reversed(nodes))
    )

    await ordered_nodes[0].send_tunnel_data(
        tunnel.tunnel_id,
        b"route-test",
        direction=direction,
    )

    actual = [
        (sender, recipient)
        for sender, recipient, _
        in transmissions
    ]

    expected = [
        (
            source.identity.node_id,
            destination.identity.node_id,
        )
        for source, destination in zip(
            ordered_nodes,
            ordered_nodes[1:],
        )
    ]

    assert len(transmissions) == 4
    assert actual == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "direction, expected_indexes",
    [
        (FORWARD, [1, 2, 3, 4]),
        (BACKWARD, [3, 2, 1, 0]),
    ],
)
async def test_real_hop_indexes(
    tunnel_nodes,
    monkeypatch,
    direction,
    expected_indexes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    install_handlers(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    sender = (
        nodes[0]
        if direction == FORWARD
        else nodes[4]
    )

    await sender.send_tunnel_data(
        tunnel.tunnel_id,
        b"hop-index-test",
        direction=direction,
    )

    actual_indexes = [
        payload["hop_index"]
        for _, _, payload
        in transmissions
    ]

    assert actual_indexes == expected_indexes


@pytest.mark.asyncio
async def test_real_payload_unchanged(
    tunnel_nodes,
    monkeypatch,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    content = secrets.token_bytes(4096)

    packet_id = await nodes[0].send_tunnel_data(
        tunnel.tunnel_id,
        content,
    )

    assert len(transmissions) == 4

    for _, _, payload in transmissions:
        assert payload["ciphertext"] == content
        assert payload["packet_id"] == packet_id
        assert payload["tunnel_id"] == tunnel.tunnel_id

    _, delivered = handlers[4].await_args.args

    assert delivered["ciphertext"] == content


@pytest.mark.asyncio
async def test_real_relays_do_not_deliver(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    await nodes[0].send_tunnel_data(
        tunnel.tunnel_id,
        b"endpoint-only-test",
    )

    for handler in handlers[:4]:
        handler.assert_not_awaited()

    handlers[4].assert_awaited_once()


@pytest.mark.asyncio
async def test_real_multiple_packets(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    packet_ids = set()

    for index in range(10):
        content = f"packet-{index}".encode()

        packet_id = await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            content,
        )

        packet_ids.add(packet_id)

    assert len(packet_ids) == 10

    assert handlers[4].await_count == 10

    delivered = [
        call.args[1]["ciphertext"]
        for call in handlers[4].await_args_list
    ]

    assert delivered == [
        f"packet-{index}".encode()
        for index in range(10)
    ]


@pytest.mark.asyncio
async def test_real_bidirectional_exchange(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    forward_id = await nodes[0].send_tunnel_data(
        tunnel.tunnel_id,
        b"request",
    )

    backward_id = await nodes[4].send_tunnel_data(
        tunnel.tunnel_id,
        b"response",
        direction=BACKWARD,
    )

    assert forward_id != backward_id

    handlers[0].assert_awaited_once()
    handlers[4].assert_awaited_once()

    assert (
        handlers[0].await_args.args[1]["ciphertext"]
        == b"response"
    )

    assert (
        handlers[4].await_args.args[1]["ciphertext"]
        == b"request"
    )

    assert_all_active(nodes, tunnel)


@pytest.mark.asyncio
async def test_real_destination_rejection(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    handlers[4].return_value = False

    with pytest.raises(TunnelDataError):
        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            b"rejected-packet",
        )

    handlers[4].assert_awaited_once()


@pytest.mark.asyncio
async def test_real_missing_delivery_handler(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    nodes[4].set_tunnel_delivery_handler(None)

    with pytest.raises(TunnelDataError):
        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            b"no-handler-test",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "relay_index",
    [1, 2, 3],
)
async def test_real_relay_failure_no_fallback(
    tunnel_nodes,
    monkeypatch,
    relay_index,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    await nodes[relay_index].stop()

    with pytest.raises(TunnelDataError):
        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            b"relay-failure-test",
        )

    handlers[4].assert_not_awaited()

    expected = [
        (
            nodes[index].identity.node_id,
            nodes[index + 1].identity.node_id,
        )
        for index in range(relay_index)
    ]

    actual = [
        (sender, recipient)
        for sender, recipient, _
        in transmissions
    ]

    assert actual == expected


@pytest.mark.asyncio
async def test_real_inactive_relay_rejected(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_handlers(nodes)

    entry = nodes[2].tunnel_storage.require(
        tunnel.tunnel_id
    )

    entry.state_machine.mark_degraded(
        "integration_test_failure"
    )

    assert entry.state == TunnelState.DEGRADED

    with pytest.raises(TunnelDataError):
        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            b"inactive-relay-test",
        )

    handlers[4].assert_not_awaited()


@pytest.mark.asyncio
async def test_real_ake_authentication(
    tunnel_nodes,
    caplog,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    install_handlers(nodes)

    caplog.clear()

    with caplog.at_level("INFO"):
        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            b"ake-authentication-test",
        )

    assert (
        caplog.text.count(
            "event=ake_peer_authenticated"
        ) >= 4
    )

    assert (
        "event=tls_peer_authenticated"
        not in caplog.text
    )

    assert (
        "event=tunnel_data_delivered"
        in caplog.text
    )

    assert (
        "event=tunnel_data_acknowledged"
        in caplog.text
    )
