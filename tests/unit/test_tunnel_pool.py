from unittest.mock import Mock

import pytest

from p2p.tunnel.models import Tunnel, TunnelRoute
from p2p.tunnel.pool import TunnelPool, TunnelPoolError
from p2p.tunnel.storage import TunnelStorage


SOURCE = b"\x01" * 32
DESTINATION = b"\x02" * 32
OTHER_DESTINATION = b"\x03" * 32

RELAYS = (
    b"\x04" * 32,
    b"\x05" * 32,
    b"\x06" * 32,
)


@pytest.fixture
def storage():
    return TunnelStorage(local_node_id=SOURCE)


@pytest.fixture
def check_e2e():
    return Mock(return_value=True)


@pytest.fixture
def pool(storage, check_e2e):
    return TunnelPool(
        storage=storage,
        check_e2e=check_e2e,
        target_size=3,
    )


def create_tunnel(
    storage,
    *,
    destination=DESTINATION,
    source=SOURCE,
    relays=RELAYS,
    activate=True,
    ttl=300,
):
    route = TunnelRoute(
        source_node_id=source,
        relay_node_ids=relays,
        destination_node_id=destination,
    )

    tunnel = Tunnel(
        route=route,
        ttl_seconds=ttl,
    )

    entry = storage.add(tunnel)

    if activate:
        for node_id in route.nodes[1:]:
            entry.state_machine.confirm_node(node_id)

        entry.state_machine.activate()

    return entry


@pytest.mark.parametrize("size", [0, 1, 2, -1, True, 3.5])
def test_invalid_pool_size(storage, check_e2e, size):
    with pytest.raises(TunnelPoolError):
        TunnelPool(
            storage=storage,
            check_e2e=check_e2e,
            target_size=size,
        )


def test_invalid_e2e_checker(storage):
    with pytest.raises(TunnelPoolError):
        TunnelPool(
            storage=storage,
            check_e2e=None,
        )


@pytest.mark.parametrize(
    "destination",
    [b"", b"x" * 31, b"x" * 33, None, SOURCE],
)
def test_invalid_destination(pool, destination):
    with pytest.raises(TunnelPoolError):
        pool.register(destination)


def test_register_destination(pool):
    assert pool.register(DESTINATION) is True
    assert pool.is_registered(DESTINATION)
    assert DESTINATION in pool.destinations


def test_duplicate_registration(pool):
    assert pool.register(DESTINATION) is True
    assert pool.register(DESTINATION) is False
    assert len(pool.destinations) == 1


def test_unregister_destination(pool):
    pool.register(DESTINATION)

    assert pool.unregister(DESTINATION) is True
    assert not pool.is_registered(DESTINATION)
    assert pool.unregister(DESTINATION) is False


def test_unregistered_selection(pool):
    with pytest.raises(TunnelPoolError):
        pool.select_tunnel(DESTINATION)


def test_unregistered_status(pool):
    with pytest.raises(TunnelPoolError):
        pool.get_status(DESTINATION)


def test_empty_pool(pool):
    pool.register(DESTINATION)

    status = pool.get_status(DESTINATION)

    assert status.active_count == 0
    assert status.missing_count == 3
    assert status.primary_tunnel_id is None
    assert not status.is_ready
    assert not status.is_available


def test_one_active_tunnel(pool, storage):
    pool.register(DESTINATION)

    entry = create_tunnel(storage)

    status = pool.get_status(DESTINATION)

    assert status.active_count == 1
    assert status.missing_count == 2
    assert status.is_available
    assert not status.is_ready
    assert status.primary_tunnel_id == entry.tunnel_id


def test_three_active_tunnels(pool, storage):
    pool.register(DESTINATION)

    entries = [
        create_tunnel(storage)
        for _ in range(3)
    ]

    status = pool.get_status(DESTINATION)

    assert status.active_count == 3
    assert status.missing_count == 0
    assert status.is_ready
    assert status.is_available
    assert len(status.standby_tunnel_ids) == 2

    assert set(status.active_tunnel_ids) == {
        entry.tunnel_id for entry in entries
    }


def test_tunnel_without_e2e(
    pool, storage, check_e2e
):
    pool.register(DESTINATION)
    create_tunnel(storage)

    check_e2e.return_value = False

    assert pool.select_tunnel(DESTINATION) is None
    assert pool.get_status(DESTINATION).active_count == 0


def test_invalid_e2e_result(
    pool, storage, check_e2e
):
    pool.register(DESTINATION)
    create_tunnel(storage)

    check_e2e.return_value = 1

    assert pool.select_tunnel(DESTINATION) is None


def test_building_tunnel_excluded(pool, storage):
    pool.register(DESTINATION)

    create_tunnel(
        storage,
        activate=False,
    )

    assert pool.get_status(DESTINATION).active_count == 0


def test_degraded_tunnel_excluded(pool, storage):
    pool.register(DESTINATION)

    entry = create_tunnel(storage)
    entry.state_machine.mark_degraded()

    assert pool.select_tunnel(DESTINATION) is None


def test_closing_tunnel_excluded(pool, storage):
    pool.register(DESTINATION)

    entry = create_tunnel(storage)
    entry.state_machine.begin_close()

    assert pool.select_tunnel(DESTINATION) is None


def test_dead_tunnel_excluded(pool, storage):
    pool.register(DESTINATION)

    entry = create_tunnel(storage)
    entry.state_machine.begin_close()
    entry.state_machine.finish_close()

    assert pool.select_tunnel(DESTINATION) is None


def test_expired_tunnel_excluded(
    pool, storage, monkeypatch
):
    pool.register(DESTINATION)

    entry = create_tunnel(storage)

    monkeypatch.setattr(
        "p2p.tunnel.models.time.time",
        lambda: entry.tunnel.expires_at + 1,
    )

    assert pool.select_tunnel(DESTINATION) is None


def test_foreign_destination_excluded(pool, storage):
    pool.register(DESTINATION)

    create_tunnel(
        storage,
        destination=OTHER_DESTINATION,
    )

    assert pool.get_status(DESTINATION).active_count == 0


def test_relay_role_excluded(pool, storage):
    pool.register(DESTINATION)

    create_tunnel(
        storage,
        source=b"\x07" * 32,
        relays=(
            SOURCE,
            RELAYS[0],
            RELAYS[1],
        ),
    )

    assert pool.get_status(DESTINATION).active_count == 0


def test_destination_role_excluded(pool, storage):
    pool.register(DESTINATION)

    create_tunnel(
        storage,
        source=DESTINATION,
        destination=SOURCE,
    )

    assert pool.get_status(DESTINATION).active_count == 0


def test_primary_is_stable(pool, storage):
    pool.register(DESTINATION)

    first = create_tunnel(storage, ttl=100)

    assert (
        pool.select_tunnel(DESTINATION)
        == first.tunnel_id
    )

    create_tunnel(storage, ttl=300)

    assert (
        pool.select_tunnel(DESTINATION)
        == first.tunnel_id
    )


def test_prefers_longer_ttl(pool, storage):
    pool.register(DESTINATION)

    create_tunnel(storage, ttl=100)
    second = create_tunnel(storage, ttl=300)

    assert (
        pool.select_tunnel(DESTINATION)
        == second.tunnel_id
    )


def test_switch_to_standby(pool, storage):
    pool.register(DESTINATION)

    first = create_tunnel(storage, ttl=300)
    second = create_tunnel(storage, ttl=200)
    create_tunnel(storage, ttl=100)

    assert (
        pool.select_tunnel(DESTINATION)
        == first.tunnel_id
    )

    first.state_machine.mark_degraded()

    status = pool.get_status(DESTINATION)

    assert status.primary_tunnel_id == second.tunnel_id
    assert status.active_count == 2
    assert status.missing_count == 1


def test_switch_after_e2e_failure(
    pool, storage, check_e2e
):
    pool.register(DESTINATION)

    first = create_tunnel(storage, ttl=300)
    second = create_tunnel(storage, ttl=200)

    assert (
        pool.select_tunnel(DESTINATION)
        == first.tunnel_id
    )

    check_e2e.side_effect = (
        lambda tunnel_id: tunnel_id != first.tunnel_id
    )

    assert (
        pool.select_tunnel(DESTINATION)
        == second.tunnel_id
    )


def test_excluded_tunnel(pool, storage):
    pool.register(DESTINATION)

    first = create_tunnel(storage, ttl=300)
    second = create_tunnel(storage, ttl=200)

    assert pool.select_tunnel(
        DESTINATION,
        excluded_tunnel_ids={first.tunnel_id},
    ) == second.tunnel_id


def test_all_tunnels_excluded(pool, storage):
    pool.register(DESTINATION)

    entry = create_tunnel(storage)

    assert pool.select_tunnel(
        DESTINATION,
        excluded_tunnel_ids={entry.tunnel_id},
    ) is None


def test_independent_destination_pools(pool, storage):
    pool.register(DESTINATION)
    pool.register(OTHER_DESTINATION)

    first = create_tunnel(storage)

    second = create_tunnel(
        storage,
        destination=OTHER_DESTINATION,
    )

    assert (
        pool.select_tunnel(DESTINATION)
        == first.tunnel_id
    )

    assert (
        pool.select_tunnel(OTHER_DESTINATION)
        == second.tunnel_id
    )


def test_used_relays(pool, storage):
    create_tunnel(storage)

    extra_relay = b"\x08" * 32

    create_tunnel(
        storage,
        relays=(
            RELAYS[0],
            RELAYS[1],
            extra_relay,
        ),
    )

    assert pool.get_used_relay_ids(DESTINATION) == (
        set(RELAYS) | {extra_relay}
    )


def test_degraded_relays_not_counted(pool, storage):
    entry = create_tunnel(storage)
    entry.state_machine.mark_degraded()

    assert pool.get_used_relay_ids(DESTINATION) == set()


def test_cleanup(pool, storage):
    pool.register(DESTINATION)

    entry = create_tunnel(storage)
    pool.select_tunnel(DESTINATION)

    entry.state_machine.mark_degraded()

    pool.cleanup()

    assert pool.get_status(
        DESTINATION
    ).primary_tunnel_id is None


def test_pool_refilled(pool, storage):
    pool.register(DESTINATION)

    entries = [
        create_tunnel(storage)
        for _ in range(3)
    ]

    assert pool.get_status(DESTINATION).is_ready

    entries[0].state_machine.mark_degraded()

    assert pool.get_status(
        DESTINATION
    ).missing_count == 1

    replacement = create_tunnel(storage)

    status = pool.get_status(DESTINATION)

    assert status.is_ready
    assert status.active_count == 3
    assert replacement.tunnel_id in status.active_tunnel_ids
    assert entries[0].tunnel_id not in status.active_tunnel_ids


def test_pool_above_target_size(pool, storage):
    pool.register(DESTINATION)

    for _ in range(4):
        create_tunnel(storage)

    status = pool.get_status(DESTINATION)

    assert status.active_count == 4
    assert status.missing_count == 0
    assert status.is_ready