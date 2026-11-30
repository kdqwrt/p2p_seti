import pytest

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
    TunnelState,
    TunnelValidationError,
    generate_tunnel_id,
)


def node_id(number: int) -> bytes:
    return number.to_bytes(32, "big")


@pytest.fixture
def route() -> TunnelRoute:
    return TunnelRoute(
        source_node_id=node_id(1),
        relay_node_ids=(
            node_id(2),
            node_id(3),
            node_id(4),
        ),
        destination_node_id=node_id(5),
    )


def test_valid_advanced_route(route):
    assert route.relay_count == 3
    assert route.hop_count == 4
    assert len(route.nodes) == 5


def test_route_node_order(route):
    assert route.nodes == tuple(
        node_id(i) for i in range(1, 6)
    )


def test_reject_two_relays():
    with pytest.raises(TunnelValidationError):
        TunnelRoute(
            source_node_id=node_id(1),
            relay_node_ids=(
                node_id(2),
                node_id(3),
            ),
            destination_node_id=node_id(4),
        )


def test_reject_direct_route():
    with pytest.raises(TunnelValidationError):
        TunnelRoute(
            source_node_id=node_id(1),
            relay_node_ids=(),
            destination_node_id=node_id(2),
        )


@pytest.mark.parametrize(
    "source,relays,destination",
    [
        (1, (2, 2, 3), 5),
        (1, (1, 2, 3), 5),
        (1, (2, 3, 5), 5),
        (1, (2, 3, 4), 1),
    ],
)
def test_reject_duplicate_nodes(
    source,
    relays,
    destination,
):
    with pytest.raises(
        TunnelValidationError,
        match="duplicate",
    ):
        TunnelRoute(
            source_node_id=node_id(source),
            relay_node_ids=tuple(
                node_id(i) for i in relays
            ),
            destination_node_id=node_id(destination),
        )


def test_reject_invalid_node_id():
    with pytest.raises(TunnelValidationError):
        TunnelRoute(
            source_node_id=b"invalid",
            relay_node_ids=(
                node_id(2),
                node_id(3),
                node_id(4),
            ),
            destination_node_id=node_id(5),
        )


def test_reject_invalid_max_hops():
    with pytest.raises(TunnelValidationError):
        TunnelRoute(
            source_node_id=node_id(1),
            relay_node_ids=(
                node_id(2),
                node_id(3),
                node_id(4),
            ),
            destination_node_id=node_id(5),
            max_hops=3,
        )


def test_reject_route_exceeding_max_hops():
    with pytest.raises(
        TunnelValidationError,
        match="exceeds",
    ):
        TunnelRoute(
            source_node_id=node_id(1),
            relay_node_ids=tuple(
                node_id(i) for i in range(2, 7)
            ),
            destination_node_id=node_id(7),
            max_hops=4,
        )


def test_route_at_max_hops():
    route = TunnelRoute(
        source_node_id=node_id(1),
        relay_node_ids=(
            node_id(2),
            node_id(3),
            node_id(4),
        ),
        destination_node_id=node_id(5),
        max_hops=4,
    )

    assert route.hop_count == route.max_hops


def test_next_hop(route):
    assert route.next_hop(node_id(1)) == node_id(2)
    assert route.next_hop(node_id(2)) == node_id(3)
    assert route.next_hop(node_id(3)) == node_id(4)
    assert route.next_hop(node_id(4)) == node_id(5)
    assert route.next_hop(node_id(5)) is None


def test_previous_hop(route):
    assert route.previous_hop(node_id(1)) is None
    assert route.previous_hop(node_id(2)) == node_id(1)
    assert route.previous_hop(node_id(3)) == node_id(2)
    assert route.previous_hop(node_id(4)) == node_id(3)
    assert route.previous_hop(node_id(5)) == node_id(4)


def test_unknown_node(route):
    with pytest.raises(TunnelValidationError):
        route.next_hop(node_id(99))


def test_tunnel_id_size():
    assert len(generate_tunnel_id()) == 16


def test_tunnel_id_uniqueness():
    identifiers = {
        generate_tunnel_id()
        for _ in range(1000)
    }

    assert len(identifiers) == 1000


def test_initial_tunnel_state(route):
    tunnel = Tunnel(route=route)

    assert tunnel.state == TunnelState.BUILDING


def test_invalid_tunnel_id(route):
    with pytest.raises(TunnelValidationError):
        Tunnel(
            route=route,
            tunnel_id=b"invalid",
        )


@pytest.mark.parametrize(
    "ttl",
    [0, -1, 1.5, True],
)
def test_invalid_ttl(route, ttl):
    with pytest.raises(TunnelValidationError):
        Tunnel(
            route=route,
            ttl_seconds=ttl,
        )


def test_expiration_timestamp(route):
    tunnel = Tunnel(
        route=route,
        created_at=1000.0,
        ttl_seconds=300,
    )

    assert tunnel.expires_at == 1300.0


def test_tunnel_not_expired(route):
    tunnel = Tunnel(
        route=route,
        created_at=1000.0,
        ttl_seconds=300,
    )

    assert not tunnel.is_expired(now=1299.0)


def test_tunnel_expired_at_boundary(route):
    tunnel = Tunnel(
        route=route,
        created_at=1000.0,
        ttl_seconds=300,
    )

    assert tunnel.is_expired(now=1300.0)


def test_remaining_ttl(route):
    tunnel = Tunnel(
        route=route,
        created_at=1000.0,
        ttl_seconds=300,
    )

    assert tunnel.remaining_ttl(now=1100.0) == 200.0


def test_remaining_ttl_after_expiration(route):
    tunnel = Tunnel(
        route=route,
        created_at=1000.0,
        ttl_seconds=300,
    )

    assert tunnel.remaining_ttl(now=1500.0) == 0.0
