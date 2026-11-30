
import asyncio
import secrets

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.data_plane import (
    TunnelDataPlane,
    TunnelDataError,
)

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
)

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.storage import TunnelStorage


NODE_IDS = tuple(
    bytes([i]) * 32
    for i in range(1, 6)
)


@pytest.fixture
def network():
    route = TunnelRoute(
        source_node_id=NODE_IDS[0],
        relay_node_ids=NODE_IDS[1:4],
        destination_node_id=NODE_IDS[4],
    )

    tunnel = Tunnel(route=route)

    contacts = {
        node_id: SimpleNamespace(node_id=node_id)
        for node_id in NODE_IDS
    }

    selected = SimpleNamespace(
        route=route,
        get_contact=contacts.get,
    )

    storages = {}
    planes = {}
    deliveries = {}
    transmissions = []

    for node_id in NODE_IDS:
        storage = TunnelStorage(node_id)

        entry = storage.add(tunnel)

        for participant in route.nodes[1:]:
            entry.state_machine.confirm_node(
                participant
            )

        entry.state_machine.activate()

        storages[node_id] = storage
        deliveries[node_id] = AsyncMock(
            return_value=True
        )

    def make_sender(sender_id):
        async def send(contact, message_type, payload):
            transmissions.append(
                (
                    sender_id,
                    contact.node_id,
                    message_type,
                    dict(payload),
                )
            )

            return await planes[
                contact.node_id
            ].handle_data(
                payload,
                peer_node_id=sender_id,
            )

        return send

    for node_id in NODE_IDS:
        planes[node_id] = TunnelDataPlane(
            storage=storages[node_id],
            route_provider=lambda _: selected,
            send=make_sender(node_id),
            deliver=deliveries[node_id],
            ack_timeout=1.0,
        )

    return SimpleNamespace(
        tunnel=tunnel,
        route=route,
        planes=planes,
        storages=storages,
        deliveries=deliveries,
        transmissions=transmissions,
        contacts=contacts,
    )


def make_payload(
    network,
    *,
    hop_index=1,
    direction=FORWARD,
):
    return {
        "tunnel_id": network.tunnel.tunnel_id,
        "packet_id": secrets.token_bytes(16),
        "direction": direction,
        "hop_index": hop_index,
        "ciphertext": b"test-ciphertext",
    }


@pytest.mark.asyncio
async def test_forward_delivery(network):
    packet_id = await network.planes[
        NODE_IDS[0]
    ].send_data(
        network.tunnel.tunnel_id,
        b"encrypted-message",
    )

    assert len(packet_id) == 16

    network.deliveries[
        NODE_IDS[4]
    ].assert_awaited_once()


@pytest.mark.asyncio
async def test_forward_exact_route(network):
    await network.planes[NODE_IDS[0]].send_data(
        network.tunnel.tunnel_id,
        b"encrypted-message",
    )

    actual = [
        (sender, recipient)
        for sender, recipient, _, _
        in network.transmissions
    ]

    expected = list(
        zip(NODE_IDS[:-1], NODE_IDS[1:])
    )

    assert actual == expected


@pytest.mark.asyncio
async def test_backward_exact_route(network):
    await network.planes[NODE_IDS[4]].send_data(
        network.tunnel.tunnel_id,
        b"encrypted-response",
        direction=BACKWARD,
    )

    actual = [
        (sender, recipient)
        for sender, recipient, _, _
        in network.transmissions
    ]

    expected = list(
        zip(
            reversed(NODE_IDS[1:]),
            reversed(NODE_IDS[:-1]),
        )
    )

    assert actual == expected

    network.deliveries[
        NODE_IDS[0]
    ].assert_awaited_once()


@pytest.mark.asyncio
async def test_ciphertext_unchanged(network):
    ciphertext = secrets.token_bytes(128)

    await network.planes[NODE_IDS[0]].send_data(
        network.tunnel.tunnel_id,
        ciphertext,
    )

    for _, _, _, payload in network.transmissions:
        assert payload["ciphertext"] == ciphertext


@pytest.mark.asyncio
async def test_packet_id_unchanged(network):
    packet_id = await network.planes[
        NODE_IDS[0]
    ].send_data(
        network.tunnel.tunnel_id,
        b"encrypted-message",
    )

    for _, _, _, payload in network.transmissions:
        assert payload["packet_id"] == packet_id


@pytest.mark.asyncio
async def test_forward_hop_indexes(network):
    await network.planes[NODE_IDS[0]].send_data(
        network.tunnel.tunnel_id,
        b"encrypted-message",
    )

    indexes = [
        payload["hop_index"]
        for _, _, _, payload
        in network.transmissions
    ]

    assert indexes == [1, 2, 3, 4]


@pytest.mark.asyncio
async def test_backward_hop_indexes(network):
    await network.planes[NODE_IDS[4]].send_data(
        network.tunnel.tunnel_id,
        b"encrypted-response",
        direction=BACKWARD,
    )

    indexes = [
        payload["hop_index"]
        for _, _, _, payload
        in network.transmissions
    ]

    assert indexes == [3, 2, 1, 0]


@pytest.mark.asyncio
async def test_relays_do_not_deliver_payload(network):
    await network.planes[NODE_IDS[0]].send_data(
        network.tunnel.tunnel_id,
        b"encrypted-message",
    )

    for node_id in NODE_IDS[1:4]:
        network.deliveries[
            node_id
        ].assert_not_awaited()


@pytest.mark.asyncio
async def test_unknown_peer_rejected(network):
    payload = make_payload(network)

    response_type, response = await network.planes[
        NODE_IDS[1]
    ].handle_data(
        payload,
        peer_node_id=b"\xff" * 32,
    )

    assert response_type == MessageType.TUNNEL_ACK
    assert response["accepted"] is False
    assert network.transmissions == []


@pytest.mark.asyncio
async def test_wrong_route_peer_rejected(network):
    response_type, response = await network.planes[
        NODE_IDS[1]
    ].handle_data(
        make_payload(network),
        peer_node_id=NODE_IDS[3],
    )

    assert response_type == MessageType.TUNNEL_ACK
    assert response["accepted"] is False
    assert network.transmissions == []


@pytest.mark.asyncio
async def test_wrong_hop_index_rejected(network):
    _, response = await network.planes[
        NODE_IDS[1]
    ].handle_data(
        make_payload(network, hop_index=2),
        peer_node_id=NODE_IDS[0],
    )

    assert response["accepted"] is False
    assert network.transmissions == []


@pytest.mark.asyncio
async def test_wrong_direction_rejected(network):
    _, response = await network.planes[
        NODE_IDS[1]
    ].handle_data(
        make_payload(
            network,
            direction=BACKWARD,
        ),
        peer_node_id=NODE_IDS[0],
    )

    assert response["accepted"] is False
    assert network.transmissions == []


@pytest.mark.asyncio
async def test_unknown_tunnel_rejected(network):
    payload = make_payload(network)
    payload["tunnel_id"] = b"\xff" * 16

    _, response = await network.planes[
        NODE_IDS[1]
    ].handle_data(
        payload,
        peer_node_id=NODE_IDS[0],
    )

    assert response["accepted"] is False


@pytest.mark.asyncio
async def test_inactive_source_rejected(network):
    entry = network.storages[
        NODE_IDS[0]
    ].require(network.tunnel.tunnel_id)

    entry.state_machine.mark_degraded(
        "test_failure"
    )

    assert entry.state == TunnelState.DEGRADED

    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )

    assert network.transmissions == []


@pytest.mark.asyncio
async def test_inactive_relay_rejected(network):
    entry = network.storages[
        NODE_IDS[2]
    ].require(network.tunnel.tunnel_id)

    entry.state_machine.mark_degraded(
        "test_failure"
    )

    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )

    network.deliveries[
        NODE_IDS[4]
    ].assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "relay_index",
    [1, 2, 3],
)
async def test_relay_cannot_initiate_data(
    network,
    relay_index,
):
    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[relay_index]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )

    assert network.transmissions == []


@pytest.mark.asyncio
async def test_source_cannot_initiate_backward(network):
    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
            direction=BACKWARD,
        )


@pytest.mark.asyncio
async def test_destination_cannot_initiate_forward(
    network,
):
    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[4]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
            direction=FORWARD,
        )


@pytest.mark.asyncio
async def test_destination_rejection_propagated(network):
    network.deliveries[
        NODE_IDS[4]
    ].return_value = False

    with pytest.raises(
        TunnelDataError,
        match="rejected",
    ):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )


@pytest.mark.asyncio
async def test_unavailable_first_relay(network):
    network.planes[NODE_IDS[0]].send = AsyncMock(
        side_effect=ConnectionRefusedError()
    )

    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )

    network.deliveries[
        NODE_IDS[4]
    ].assert_not_awaited()


@pytest.mark.asyncio
async def test_unavailable_middle_relay(network):
    network.planes[NODE_IDS[1]].send = AsyncMock(
        side_effect=ConnectionRefusedError()
    )

    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )

    network.deliveries[
        NODE_IDS[4]
    ].assert_not_awaited()


@pytest.mark.asyncio
async def test_ack_timeout(network):
    async def slow_send(*args):
        await asyncio.sleep(1)

    plane = network.planes[NODE_IDS[0]]
    plane.send = slow_send
    plane.ack_timeout = 0.01

    with pytest.raises(TunnelDataError):
        await plane.send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    ["tunnel_id", "packet_id"],
)
async def test_invalid_ack_rejected(network, field):
    async def invalid_ack(contact, message_type, payload):
        response = {
            "tunnel_id": payload["tunnel_id"],
            "packet_id": payload["packet_id"],
            "accepted": True,
        }

        response[field] = bytes(
            value ^ 0xff
            for value in response[field]
        )

        return MessageType.TUNNEL_ACK, response

    plane = network.planes[NODE_IDS[0]]
    plane.send = invalid_ack

    with pytest.raises(TunnelDataError):
        await plane.send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )


@pytest.mark.asyncio
async def test_unexpected_response_type(network):
    network.planes[NODE_IDS[0]].send = AsyncMock(
        return_value=(
            MessageType.TUNNEL_COMMIT_OK,
            {
                "tunnel_id": network.tunnel.tunnel_id,
            },
        )
    )

    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )


@pytest.mark.asyncio
async def test_missing_route_rejected(network):
    plane = network.planes[NODE_IDS[0]]
    plane.route_provider = lambda _: None

    with pytest.raises(TunnelDataError):
        await plane.send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )

    assert network.transmissions == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ciphertext",
    [
        pytest.param(b"", id="empty"),
        pytest.param("not-bytes", id="string"),
        pytest.param(b"x" * 60001, id="oversized"),
    ],
)
async def test_invalid_ciphertext_rejected(
    network,
    ciphertext,
):
    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            ciphertext,
        )

    assert network.transmissions == []


@pytest.mark.asyncio
async def test_no_direct_fallback(network):
    network.planes[NODE_IDS[2]].send = AsyncMock(
        side_effect=ConnectionRefusedError()
    )

    with pytest.raises(TunnelDataError):
        await network.planes[
            NODE_IDS[0]
        ].send_data(
            network.tunnel.tunnel_id,
            b"encrypted-message",
        )

    for sender, recipient, _, _ in network.transmissions:
        assert not (
            sender == NODE_IDS[0]
            and recipient == NODE_IDS[4]
        )

    network.deliveries[
        NODE_IDS[4]
    ].assert_not_awaited()
