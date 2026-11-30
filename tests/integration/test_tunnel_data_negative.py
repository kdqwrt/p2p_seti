
import secrets

from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import encode_payload

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
)

from test_tunnel_build_ake import (
    tunnel_nodes,
    build_fixed_route,
)

from test_tunnel_build_negative import exchange

from test_tunnel_data_ake import install_handlers


def make_data(
    tunnel,
    *,
    hop_index=1,
    direction=FORWARD,
):
    return {
        "tunnel_id": tunnel.tunnel_id,
        "packet_id": secrets.token_bytes(16),
        "direction": direction,
        "hop_index": hop_index,
        "ciphertext": b"negative-test-payload",
    }


def assert_rejected(
    response_type,
    response,
    payload,
):
    assert response_type == MessageType.TUNNEL_ACK

    assert response["tunnel_id"] == payload["tunnel_id"]
    assert response["packet_id"] == payload["packet_id"]
    assert response["accepted"] is False


def assert_no_delivery(handlers):
    for handler in handlers:
        handler.assert_not_awaited()


@pytest.mark.asyncio
async def test_data_from_wrong_peer(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(tunnel)

    response_type, response = await exchange(
        nodes[3],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target_index",
    [2, 3, 4],
)
async def test_data_cannot_skip_relays(
    tunnel_nodes,
    target_index,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(
        tunnel,
        hop_index=target_index,
    )

    response_type, response = await exchange(
        nodes[0],
        nodes[target_index],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "hop_index",
    [0, 2, 4, 255],
)
async def test_data_wrong_hop_index(
    tunnel_nodes,
    hop_index,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(
        tunnel,
        hop_index=hop_index,
    )

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)


@pytest.mark.asyncio
async def test_data_wrong_direction(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(
        tunnel,
        direction=BACKWARD,
    )

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)


@pytest.mark.asyncio
async def test_data_unknown_tunnel(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(tunnel)

    payload["tunnel_id"] = secrets.token_bytes(16)

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)


@pytest.mark.asyncio
async def test_data_degraded_tunnel(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    entry = nodes[1].tunnel_storage.require(
        tunnel.tunnel_id
    )

    entry.state_machine.mark_degraded(
        "negative_test"
    )

    payload = make_data(tunnel)

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)


@pytest.mark.asyncio
async def test_data_closing_tunnel(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    entry = nodes[1].tunnel_storage.require(
        tunnel.tunnel_id
    )

    entry.state_machine.begin_close(
        "negative_test"
    )

    payload = make_data(tunnel)

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field, value",
    [
        ("packet_id", b"invalid"),
        ("direction", "invalid"),
        ("ciphertext", b""),
        ("hop_index", -1),
        ("tunnel_id", b"invalid"),
    ],
)
async def test_malformed_data(
    tunnel_nodes,
    field,
    value,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(tunnel)
    payload[field] = value

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        encode_payload(payload),
        raw_payload=True,
    )

    assert response_type == MessageType.ERROR
    assert response["code"] == "INVALID_PAYLOAD"

    assert_no_delivery(handlers)


@pytest.mark.asyncio
async def test_data_rpc_replay(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(tunnel)
    request_id = secrets.token_bytes(16)

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
        request_id=request_id,
    )

    assert response_type == MessageType.TUNNEL_ACK
    assert response["accepted"] is True

    handlers[4].assert_awaited_once()

    # Повтор того же RPC в новой AKE-сессии.
    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
        request_id=request_id,
    )

    assert response_type == MessageType.ERROR
    assert response["code"] == "REPLAY_DETECTED"

    # Повторной доставки быть не должно.
    handlers[4].assert_awaited_once()


@pytest.mark.asyncio
async def test_invalid_packet_does_not_break_tunnel(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)
    handlers = install_handlers(nodes)

    payload = make_data(
        tunnel,
        hop_index=3,
    )

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert_rejected(
        response_type,
        response,
        payload,
    )

    assert_no_delivery(handlers)

    # После отклонения неправильного пакета
    # корректная передача должна работать.
    packet_id = await nodes[0].send_tunnel_data(
        tunnel.tunnel_id,
        b"valid-packet-after-rejection",
    )

    assert len(packet_id) == 16

    handlers[4].assert_awaited_once()
