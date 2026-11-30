import time

from dataclasses import replace

import pytest

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
    TunnelState,
    TunnelValidationError,
)

from p2p.tunnel.storage import (
    TunnelStorage,
    TunnelRole,
    TunnelStorageError,
    TunnelNotFoundError,
    TunnelConflictError,
)


def node_id(number):
    return number.to_bytes(32, "big")


SOURCE = node_id(1)
RELAY_1 = node_id(2)
RELAY_2 = node_id(3)
RELAY_3 = node_id(4)
DESTINATION = node_id(5)
UNKNOWN = node_id(99)


@pytest.fixture
def route():
    return TunnelRoute(
        source_node_id=SOURCE,
        relay_node_ids=(
            RELAY_1,
            RELAY_2,
            RELAY_3,
        ),
        destination_node_id=DESTINATION,
    )


@pytest.fixture
def tunnel(route):
    return Tunnel(
        route=route,
        ttl_seconds=300,
    )


@pytest.fixture
def storage():
    return TunnelStorage(SOURCE)


def activate(entry):
    machine = entry.state_machine

    for participant in machine.required_confirmations:
        machine.confirm_node(participant)

    machine.activate()

    return entry


def test_empty_storage(storage):
    assert len(storage) == 0
    assert storage.entries() == ()
    assert storage.active_entries() == ()


def test_register_tunnel(storage, tunnel):
    entry = storage.add(tunnel)

    assert len(storage) == 1
    assert entry.tunnel == tunnel
    assert entry.tunnel_id == tunnel.tunnel_id
    assert entry.state == TunnelState.BUILDING


def test_get_existing_tunnel(storage, tunnel):
    entry = storage.add(tunnel)

    assert storage.get(tunnel.tunnel_id) is entry


def test_get_unknown_tunnel(storage, tunnel):
    assert storage.get(tunnel.tunnel_id) is None


def test_require_unknown_tunnel(storage, tunnel):
    with pytest.raises(TunnelNotFoundError):
        storage.require(tunnel.tunnel_id)


def test_contains_tunnel(storage, tunnel):
    assert not storage.contains(tunnel.tunnel_id)

    storage.add(tunnel)

    assert storage.contains(tunnel.tunnel_id)


def test_reject_duplicate_tunnel(storage, tunnel):
    storage.add(tunnel)

    with pytest.raises(TunnelConflictError):
        storage.add(tunnel)

    assert len(storage) == 1


def test_reject_conflicting_route(storage, tunnel):
    storage.add(tunnel)

    conflicting_route = TunnelRoute(
        source_node_id=SOURCE,
        relay_node_ids=(
            RELAY_3,
            RELAY_2,
            RELAY_1,
        ),
        destination_node_id=DESTINATION,
    )

    conflicting = replace(
        tunnel,
        route=conflicting_route,
    )

    with pytest.raises(TunnelConflictError):
        storage.add(conflicting)


def test_reject_unrelated_local_node(tunnel):
    storage = TunnelStorage(UNKNOWN)

    with pytest.raises(
        TunnelStorageError,
        match="not part",
    ):
        storage.add(tunnel)


def test_reject_expired_tunnel(storage, tunnel):
    expired = replace(
        tunnel,
        created_at=time.time() - 301,
    )

    with pytest.raises(
        TunnelStorageError,
        match="expired",
    ):
        storage.add(expired)


@pytest.mark.parametrize(
    "state",
    [
        TunnelState.ACTIVE,
        TunnelState.DEGRADED,
        TunnelState.CLOSING,
        TunnelState.DEAD,
    ],
)
def test_reject_non_building_tunnel(
    storage,
    tunnel,
    state,
):
    invalid = replace(
        tunnel,
        state=state,
    )

    with pytest.raises(
        TunnelStorageError,
        match="BUILDING",
    ):
        storage.add(invalid)


def test_reject_invalid_tunnel_object(storage):
    with pytest.raises(TunnelStorageError):
        storage.add(None)


@pytest.mark.parametrize(
    "value",
    [
        b"",
        b"x" * 31,
        b"x" * 33,
        "invalid",
        None,
    ],
)
def test_reject_invalid_local_node_id(value):
    with pytest.raises(TunnelValidationError):
        TunnelStorage(value)


@pytest.mark.parametrize(
    "value",
    [
        0,
        -1,
        True,
        1.5,
        "10",
        None,
    ],
)
def test_reject_invalid_capacity(value):
    with pytest.raises(TunnelStorageError):
        TunnelStorage(
            SOURCE,
            max_entries=value,
        )


@pytest.mark.parametrize(
    "value",
    [
        b"",
        b"x" * 15,
        b"x" * 17,
        "invalid",
        None,
    ],
)
def test_reject_invalid_tunnel_id(
    storage,
    value,
):
    with pytest.raises(TunnelStorageError):
        storage.get(value)


@pytest.mark.parametrize(
    "local_node,role,index,previous,next_node",
    [
        (
            SOURCE,
            TunnelRole.SOURCE,
            0,
            None,
            RELAY_1,
        ),
        (
            RELAY_1,
            TunnelRole.RELAY,
            1,
            SOURCE,
            RELAY_2,
        ),
        (
            RELAY_2,
            TunnelRole.RELAY,
            2,
            RELAY_1,
            RELAY_3,
        ),
        (
            RELAY_3,
            TunnelRole.RELAY,
            3,
            RELAY_2,
            DESTINATION,
        ),
        (
            DESTINATION,
            TunnelRole.DESTINATION,
            4,
            RELAY_3,
            None,
        ),
    ],
)
def test_local_role_and_neighbors(
    tunnel,
    local_node,
    role,
    index,
    previous,
    next_node,
):
    storage = TunnelStorage(local_node)
    entry = storage.add(tunnel)

    assert entry.role == role
    assert entry.hop_index == index
    assert entry.previous_hop == previous
    assert entry.next_hop == next_node


def test_forward_direction(tunnel):
    storage = TunnelStorage(RELAY_2)
    entry = storage.add(tunnel)

    assert entry.incoming_peer(
        "forward"
    ) == RELAY_1

    assert entry.outgoing_peer(
        "forward"
    ) == RELAY_3


def test_backward_direction(tunnel):
    storage = TunnelStorage(RELAY_2)
    entry = storage.add(tunnel)

    assert entry.incoming_peer(
        "backward"
    ) == RELAY_3

    assert entry.outgoing_peer(
        "backward"
    ) == RELAY_1


@pytest.mark.parametrize(
    "direction",
    [
        "unknown",
        None,
        1,
        True,
    ],
)
def test_reject_invalid_direction(
    storage,
    tunnel,
    direction,
):
    entry = storage.add(tunnel)

    with pytest.raises(TunnelStorageError):
        entry.incoming_peer(direction)

    with pytest.raises(TunnelStorageError):
        entry.outgoing_peer(direction)


def test_source_direction(storage, tunnel):
    entry = storage.add(tunnel)

    assert entry.incoming_peer(
        "forward"
    ) is None

    assert entry.outgoing_peer(
        "backward"
    ) is None


def test_destination_direction(tunnel):
    storage = TunnelStorage(DESTINATION)
    entry = storage.add(tunnel)

    assert entry.outgoing_peer(
        "forward"
    ) is None

    assert entry.incoming_peer(
        "backward"
    ) is None


def test_accept_valid_forward_peer(tunnel):
    storage = TunnelStorage(RELAY_2)

    entry = activate(
        storage.add(tunnel)
    )

    entry.validate_incoming_peer(
        peer_node_id=RELAY_1,
        direction="forward",
        hop_index=2,
    )


def test_accept_valid_backward_peer(tunnel):
    storage = TunnelStorage(RELAY_2)

    entry = activate(
        storage.add(tunnel)
    )

    entry.validate_incoming_peer(
        peer_node_id=RELAY_3,
        direction="backward",
        hop_index=2,
    )


@pytest.mark.parametrize(
    "peer",
    [
        SOURCE,
        RELAY_2,
        RELAY_3,
        DESTINATION,
        UNKNOWN,
    ],
)
def test_reject_unexpected_peer(tunnel, peer):
    storage = TunnelStorage(RELAY_2)

    entry = activate(
        storage.add(tunnel)
    )

    with pytest.raises(
        TunnelStorageError,
        match="Unexpected",
    ):
        entry.validate_incoming_peer(
            peer_node_id=peer,
            direction="forward",
            hop_index=2,
        )


@pytest.mark.parametrize(
    "index",
    [
        0,
        1,
        3,
        4,
        -1,
        True,
        2.0,
        "2",
    ],
)
def test_reject_wrong_hop_index(
    tunnel,
    index,
):
    storage = TunnelStorage(RELAY_2)

    entry = activate(
        storage.add(tunnel)
    )

    with pytest.raises(
        TunnelStorageError,
        match="hop_index",
    ):
        entry.validate_incoming_peer(
            peer_node_id=RELAY_1,
            direction="forward",
            hop_index=index,
        )


def test_reject_data_on_building_tunnel(tunnel):
    storage = TunnelStorage(RELAY_2)
    entry = storage.add(tunnel)

    with pytest.raises(
        TunnelStorageError,
        match="not active",
    ):
        entry.validate_incoming_peer(
            peer_node_id=RELAY_1,
            direction="forward",
            hop_index=2,
        )


def test_reject_invalid_peer_id(tunnel):
    storage = TunnelStorage(RELAY_2)

    entry = activate(
        storage.add(tunnel)
    )

    with pytest.raises(
        TunnelStorageError,
        match="NodeID",
    ):
        entry.validate_incoming_peer(
            peer_node_id=b"invalid",
            direction="forward",
            hop_index=2,
        )


def test_reject_incoming_forward_at_source(
    storage,
    tunnel,
):
    entry = activate(
        storage.add(tunnel)
    )

    with pytest.raises(
        TunnelStorageError,
        match="not allowed",
    ):
        entry.validate_incoming_peer(
            peer_node_id=RELAY_1,
            direction="forward",
            hop_index=0,
        )


def test_state_changes_are_visible(
    storage,
    tunnel,
):
    entry = storage.add(tunnel)

    assert entry.state == TunnelState.BUILDING

    activate(entry)

    assert entry.state == TunnelState.ACTIVE

    assert (
        storage.require(tunnel.tunnel_id).state
        == TunnelState.ACTIVE
    )


def test_require_active(storage, tunnel):
    entry = activate(
        storage.add(tunnel)
    )

    assert (
        storage.require_active(tunnel.tunnel_id)
        is entry
    )


def test_require_active_rejects_building(
    storage,
    tunnel,
):
    storage.add(tunnel)

    with pytest.raises(TunnelStorageError):
        storage.require_active(tunnel.tunnel_id)


def test_require_active_rejects_degraded(
    storage,
    tunnel,
):
    entry = activate(
        storage.add(tunnel)
    )

    entry.state_machine.mark_degraded()

    with pytest.raises(TunnelStorageError):
        storage.require_active(tunnel.tunnel_id)


def test_active_entries(storage, route):
    first = storage.add(
        Tunnel(route=route)
    )

    storage.add(
        Tunnel(route=route)
    )

    activate(first)

    assert storage.active_entries() == (first,)


def test_filter_by_state(storage, route):
    first = storage.add(
        Tunnel(route=route)
    )

    second = storage.add(
        Tunnel(route=route)
    )

    activate(first)

    assert storage.entries(
        state=TunnelState.ACTIVE
    ) == (first,)

    assert storage.entries(
        state=TunnelState.BUILDING
    ) == (second,)


def test_filter_by_role(storage, tunnel):
    entry = storage.add(tunnel)

    assert storage.entries(
        role=TunnelRole.SOURCE
    ) == (entry,)

    assert storage.entries(
        role=TunnelRole.RELAY
    ) == ()


def test_filter_by_state_and_role(
    storage,
    tunnel,
):
    entry = activate(
        storage.add(tunnel)
    )

    assert storage.entries(
        state=TunnelState.ACTIVE,
        role=TunnelRole.SOURCE,
    ) == (entry,)


def test_reject_invalid_state_filter(storage):
    with pytest.raises(TunnelStorageError):
        storage.entries(state="ACTIVE")


def test_reject_invalid_role_filter(storage):
    with pytest.raises(TunnelStorageError):
        storage.entries(role="SOURCE")


def test_active_tunnels_to_destination(
    storage,
    route,
):
    first = activate(
        storage.add(Tunnel(route=route))
    )

    second = activate(
        storage.add(Tunnel(route=route))
    )

    storage.add(Tunnel(route=route))

    assert storage.active_to(
        DESTINATION
    ) == (first, second)


def test_active_to_unknown_destination(
    storage,
    tunnel,
):
    activate(storage.add(tunnel))

    assert storage.active_to(UNKNOWN) == ()


def test_active_to_excludes_relay(tunnel):
    storage = TunnelStorage(RELAY_2)

    activate(storage.add(tunnel))

    assert storage.active_to(
        DESTINATION
    ) == ()


def test_storage_capacity(route):
    storage = TunnelStorage(
        SOURCE,
        max_entries=1,
    )

    storage.add(Tunnel(route=route))

    with pytest.raises(
        TunnelStorageError,
        match="capacity",
    ):
        storage.add(Tunnel(route=route))

    assert len(storage) == 1


def test_expire_building_tunnel(
    storage,
    tunnel,
):
    entry = storage.add(tunnel)

    expired = storage.expire(
        now=tunnel.expires_at
    )

    assert expired == (tunnel.tunnel_id,)
    assert entry.state == TunnelState.DEAD


def test_expire_active_tunnel(
    storage,
    tunnel,
):
    entry = activate(
        storage.add(tunnel)
    )

    expired = storage.expire(
        now=tunnel.expires_at
    )

    assert expired == (tunnel.tunnel_id,)
    assert entry.state == TunnelState.CLOSING


def test_expire_degraded_tunnel(
    storage,
    tunnel,
):
    entry = activate(
        storage.add(tunnel)
    )

    entry.state_machine.mark_degraded()

    expired = storage.expire(
        now=tunnel.expires_at
    )

    assert expired == (tunnel.tunnel_id,)
    assert entry.state == TunnelState.CLOSING


def test_expiration_is_idempotent(
    storage,
    tunnel,
):
    storage.add(tunnel)

    storage.expire(
        now=tunnel.expires_at
    )

    assert storage.expire(
        now=tunnel.expires_at
    ) == ()


def test_not_expired_before_deadline(
    storage,
    tunnel,
):
    entry = storage.add(tunnel)

    assert storage.expire(
        now=tunnel.expires_at - 1
    ) == ()

    assert entry.state == TunnelState.BUILDING


def test_remaining_ttl(storage, tunnel):
    entry = storage.add(tunnel)

    assert entry.remaining_ttl(
        now=tunnel.created_at + 100
    ) == 200

    assert entry.remaining_ttl(
        now=tunnel.expires_at + 1
    ) == 0


def test_remove_dead_tunnel(storage, tunnel):
    entry = storage.add(tunnel)

    entry.state_machine.fail_build()

    removed = storage.remove(
        tunnel.tunnel_id
    )

    assert removed is entry
    assert len(storage) == 0


def test_reject_remove_building_tunnel(
    storage,
    tunnel,
):
    storage.add(tunnel)

    with pytest.raises(
        TunnelStorageError,
        match="DEAD",
    ):
        storage.remove(tunnel.tunnel_id)


def test_reject_remove_active_tunnel(
    storage,
    tunnel,
):
    activate(storage.add(tunnel))

    with pytest.raises(
        TunnelStorageError,
        match="DEAD",
    ):
        storage.remove(tunnel.tunnel_id)


def test_reject_remove_closing_tunnel(
    storage,
    tunnel,
):
    entry = activate(
        storage.add(tunnel)
    )

    entry.state_machine.begin_close()

    with pytest.raises(
        TunnelStorageError,
        match="DEAD",
    ):
        storage.remove(tunnel.tunnel_id)


def test_remove_after_cleanup(storage, tunnel):
    entry = activate(
        storage.add(tunnel)
    )

    entry.state_machine.begin_close()
    entry.state_machine.finish_close()

    storage.remove(tunnel.tunnel_id)

    assert len(storage) == 0


def test_cleanup_dead_tunnels(storage, route):
    first = storage.add(
        Tunnel(route=route)
    )

    second = storage.add(
        Tunnel(route=route)
    )

    third = activate(
        storage.add(Tunnel(route=route))
    )

    first.state_machine.fail_build()
    second.state_machine.fail_build()

    removed = storage.cleanup_dead()

    assert set(removed) == {
        first.tunnel_id,
        second.tunnel_id,
    }

    assert len(storage) == 1

    assert storage.require(
        third.tunnel_id
    ) is third


def test_cleanup_empty_storage(storage):
    assert storage.cleanup_dead() == ()


def test_capacity_restored_after_cleanup(route):
    storage = TunnelStorage(
        SOURCE,
        max_entries=1,
    )

    first = storage.add(
        Tunnel(route=route)
    )

    first.state_machine.fail_build()

    storage.cleanup_dead()

    second = storage.add(
        Tunnel(route=route)
    )

    assert len(storage) == 1

    assert storage.contains(
        second.tunnel_id
    )


def test_independent_local_storages(tunnel):
    source_storage = TunnelStorage(SOURCE)
    relay_storage = TunnelStorage(RELAY_1)

    source_entry = source_storage.add(tunnel)
    relay_entry = relay_storage.add(tunnel)

    activate(source_entry)

    assert source_entry.state == TunnelState.ACTIVE

    assert relay_entry.state == TunnelState.BUILDING

    assert (
        source_entry.tunnel_id
        == relay_entry.tunnel_id
    )


def test_multiple_tunnels_same_route(
    storage,
    route,
):
    entries = [
        activate(
            storage.add(Tunnel(route=route))
        )
        for _ in range(3)
    ]

    assert len(storage) == 3

    assert len({
        entry.tunnel_id
        for entry in entries
    }) == 3

    assert len(
        storage.active_to(DESTINATION)
    ) == 3
