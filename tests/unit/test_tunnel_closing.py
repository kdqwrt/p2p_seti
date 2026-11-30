from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.storage import TunnelStorage

from p2p.tunnel.closing import (
    TunnelCloser,
    TunnelCloseError,
)


SOURCE = b"\x01" * 32
RELAY_1 = b"\x02" * 32
RELAY_2 = b"\x03" * 32
RELAY_3 = b"\x04" * 32
DESTINATION = b"\x05" * 32


def make_context(local_node_id=SOURCE):

    tunnel = Tunnel(
        route=TunnelRoute(
            source_node_id=SOURCE,
            relay_node_ids=(
                RELAY_1,
                RELAY_2,
                RELAY_3,
            ),
            destination_node_id=DESTINATION,
        ),
        ttl_seconds=300,
    )

    storage = TunnelStorage(
        local_node_id
    )

    entry = storage.add(
        tunnel
    )

    for node_id in tunnel.route.nodes[1:]:

        entry.state_machine.confirm_node(
            node_id
        )

    entry.state_machine.activate()

    closer = TunnelCloser(
        storage=storage,
        route_provider=lambda _: None,
        send=AsyncMock(),
    )

    return storage, entry, closer


@pytest.mark.asyncio
async def test_local_close_without_route():

    storage, entry, closer = make_context()

    result = await closer.close_tunnel(
        entry.tunnel_id
    )

    assert result is False

    assert entry.state == TunnelState.DEAD

    assert storage.get(
        entry.tunnel_id
    ) is None


@pytest.mark.asyncio
async def test_close_degraded_tunnel():

    storage, entry, closer = make_context()

    entry.state_machine.mark_degraded()

    await closer.close_tunnel(
        entry.tunnel_id
    )

    assert entry.state == TunnelState.DEAD

    assert len(storage) == 0


@pytest.mark.asyncio
async def test_relay_cannot_initiate_close():

    storage, entry, closer = make_context(
        RELAY_1
    )

    with pytest.raises(TunnelCloseError):

        await closer.close_tunnel(
            entry.tunnel_id
        )

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_destination_accepts_close():

    storage, entry, closer = make_context(
        DESTINATION
    )

    response_type, response = (
        await closer.handle_close(
            {
                "tunnel_id": entry.tunnel_id,
                "hop_index": 4,
                "reason": "close_requested",
            },
            peer_node_id=RELAY_3,
        )
    )

    assert (
        response_type
        == MessageType.TUNNEL_CLOSE_ACK
    )

    assert response["accepted"] is True

    assert entry.state == TunnelState.DEAD

    assert len(storage) == 0


@pytest.mark.asyncio
async def test_wrong_peer_rejected():

    storage, entry, closer = make_context(
        DESTINATION
    )

    _, response = await closer.handle_close(
        {
            "tunnel_id": entry.tunnel_id,
            "hop_index": 4,
            "reason": "close_requested",
        },
        peer_node_id=SOURCE,
    )

    assert response["accepted"] is False

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_wrong_hop_rejected():

    storage, entry, closer = make_context(
        DESTINATION
    )

    _, response = await closer.handle_close(
        {
            "tunnel_id": entry.tunnel_id,
            "hop_index": 3,
            "reason": "close_requested",
        },
        peer_node_id=RELAY_3,
    )

    assert response["accepted"] is False

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_unknown_tunnel():

    storage, entry, closer = make_context()

    result = await closer.close_tunnel(
        b"\xff" * 16
    )

    assert result is False

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_duplicate_close():

    storage, entry, closer = make_context()

    await closer.close_tunnel(
        entry.tunnel_id
    )

    result = await closer.close_tunnel(
        entry.tunnel_id
    )

    assert result is False

    assert len(storage) == 0


@pytest.mark.parametrize(
    "local_node_id",
    [
        SOURCE,
        RELAY_1,
        RELAY_2,
        RELAY_3,
        DESTINATION,
    ],
    ids=[
        "source",
        "relay_1",
        "relay_2",
        "relay_3",
        "destination",
    ],
)
def test_expired_tunnel_removed(local_node_id):

    storage, entry, closer = make_context(
        local_node_id
    )

    removed = closer.cleanup_expired(
        now=entry.tunnel.expires_at + 1
    )

    assert entry.tunnel_id in removed

    assert entry.state == TunnelState.DEAD

    assert len(storage) == 0


def test_unexpired_tunnel_preserved():

    storage, entry, closer = make_context()

    assert closer.cleanup_expired() == ()

    assert entry.state == TunnelState.ACTIVE

    assert len(storage) == 1


def test_cleanup_closing_tunnel():

    storage, entry, closer = make_context()

    entry.state_machine.begin_close()

    removed = closer.cleanup_expired()

    assert entry.tunnel_id in removed

    assert len(storage) == 0


def test_cleanup_dead_tunnel():

    storage, entry, closer = make_context()

    entry.state_machine.begin_close()

    entry.state_machine.finish_close()

    removed = closer.cleanup_expired()

    assert entry.tunnel_id in removed

    assert len(storage) == 0


def test_cleanup_idempotent():

    storage, entry, closer = make_context()

    entry.state_machine.begin_close()

    closer.cleanup_expired()

    assert closer.cleanup_expired() == ()