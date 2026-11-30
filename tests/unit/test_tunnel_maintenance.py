import time

from unittest.mock import AsyncMock

import pytest

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.storage import TunnelStorage

from p2p.tunnel.health import TunnelHealthChecker

from p2p.tunnel.maintenance import (
    TunnelMaintenance,
    TunnelMaintenanceError,
)


SOURCE = b"\x01" * 32

RELAY_1 = b"\x02" * 32

RELAY_2 = b"\x03" * 32

RELAY_3 = b"\x04" * 32

DESTINATION = b"\x05" * 32


def make_tunnel():

    return Tunnel(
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


def activate(storage, tunnel):

    entry = storage.add(
        tunnel
    )

    for node_id in tunnel.route.nodes[1:]:

        entry.state_machine.confirm_node(
            node_id
        )

    entry.state_machine.activate()

    return entry


@pytest.fixture
def context():

    storage = TunnelStorage(
        SOURCE
    )

    tunnel = make_tunnel()

    entry = activate(
        storage,
        tunnel,
    )

    checker = TunnelHealthChecker(
        storage=storage,
        route_provider=lambda _: None,
        send=AsyncMock(),
    )

    checker.check = AsyncMock(
        return_value=True
    )

    maintenance = TunnelMaintenance(
        storage=storage,
        health_checker=checker,
        failure_threshold=2,
    )

    return (
        storage,
        entry,
        checker,
        maintenance,
    )


@pytest.mark.asyncio
async def test_successful_check(context):

    storage, entry, checker, maintenance = context

    await maintenance.run_once()

    checker.check.assert_awaited_once_with(
        entry.tunnel_id
    )

    status = maintenance.get_status(
        entry.tunnel_id
    )

    assert status.successful_checks == 1

    assert status.failed_checks == 0

    assert status.consecutive_failures == 0

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_single_failure(context):

    storage, entry, checker, maintenance = context

    checker.check.return_value = False

    await maintenance.run_once()

    status = maintenance.get_status(
        entry.tunnel_id
    )

    assert status.consecutive_failures == 1

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_two_failures_degrade_tunnel(context):

    storage, entry, checker, maintenance = context

    checker.check.return_value = False

    await maintenance.run_once()

    await maintenance.run_once()

    assert entry.state == TunnelState.DEGRADED

    status = maintenance.get_status(
        entry.tunnel_id
    )

    assert status.failed_checks == 2

    assert status.consecutive_failures == 2


@pytest.mark.asyncio
async def test_success_resets_failures(context):

    storage, entry, checker, maintenance = context

    checker.check.side_effect = [
        False,
        True,
        False,
    ]

    for _ in range(3):

        await maintenance.run_once()

    status = maintenance.get_status(
        entry.tunnel_id
    )

    assert status.failed_checks == 2

    assert status.successful_checks == 1

    assert status.consecutive_failures == 1

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_degraded_tunnel_not_checked(context):

    storage, entry, checker, maintenance = context

    entry.state_machine.mark_degraded()

    await maintenance.run_once()

    checker.check.assert_not_awaited()


@pytest.mark.asyncio
async def test_building_tunnel_not_checked(context):

    storage, entry, checker, maintenance = context

    building = storage.add(
        make_tunnel()
    )

    await maintenance.run_once()

    checker.check.assert_awaited_once_with(
        entry.tunnel_id
    )

    assert building.state == TunnelState.BUILDING


@pytest.mark.parametrize(
    "local_node_id",
    [
        RELAY_1,
        RELAY_2,
        RELAY_3,
        DESTINATION,
    ],
    ids=[
        "relay_1",
        "relay_2",
        "relay_3",
        "destination",
    ],
)
@pytest.mark.asyncio
async def test_only_source_initiates_checks(
    local_node_id,
):

    storage = TunnelStorage(
        local_node_id
    )

    activate(
        storage,
        make_tunnel(),
    )

    checker = TunnelHealthChecker(
        storage=storage,
        route_provider=lambda _: None,
        send=AsyncMock(),
    )

    checker.check = AsyncMock(
        return_value=True
    )

    maintenance = TunnelMaintenance(
        storage=storage,
        health_checker=checker,
    )

    await maintenance.run_once()

    checker.check.assert_not_awaited()


def test_expired_active_tunnel(context):

    storage, entry, checker, maintenance = context

    expired = maintenance.expire_tunnels(
        now=entry.tunnel.expires_at + 1
    )

    assert entry.tunnel_id in expired

    assert entry.state == TunnelState.CLOSING


def test_expired_building_tunnel(context):

    storage, entry, checker, maintenance = context

    building = storage.add(
        make_tunnel()
    )

    expired = maintenance.expire_tunnels(
        now=building.tunnel.expires_at + 1
    )

    assert building.tunnel_id in expired

    assert building.state == TunnelState.DEAD


def test_expired_degraded_tunnel(context):

    storage, entry, checker, maintenance = context

    entry.state_machine.mark_degraded()

    maintenance.expire_tunnels(
        now=entry.tunnel.expires_at + 1
    )

    assert entry.state == TunnelState.CLOSING


def test_unexpired_tunnel_preserved(context):

    storage, entry, checker, maintenance = context

    expired = maintenance.expire_tunnels(
        now=time.time()
    )

    assert expired == ()

    assert entry.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_cleanup_removed_tunnel(context):

    storage, entry, checker, maintenance = context

    await maintenance.run_once()

    entry.state_machine.begin_close()

    entry.state_machine.finish_close()

    storage.remove(
        entry.tunnel_id
    )

    assert maintenance.cleanup_statuses() == 1

    assert maintenance.get_status(
        entry.tunnel_id
    ) is None


@pytest.mark.asyncio
async def test_cleanup_closing_tunnel(context):

    storage, entry, checker, maintenance = context

    await maintenance.run_once()

    entry.state_machine.begin_close()

    assert maintenance.cleanup_statuses() == 1


@pytest.mark.asyncio
async def test_independent_tunnel_statistics(context):

    storage, first, checker, maintenance = context

    second = activate(
        storage,
        make_tunnel(),
    )

    async def check(tunnel_id):

        return tunnel_id == second.tunnel_id

    checker.check.side_effect = check

    await maintenance.run_once()

    await maintenance.run_once()

    assert first.state == TunnelState.DEGRADED

    assert second.state == TunnelState.ACTIVE

    first_status = maintenance.get_status(
        first.tunnel_id
    )

    second_status = maintenance.get_status(
        second.tunnel_id
    )

    assert first_status.failed_checks == 2

    assert second_status.successful_checks == 2


@pytest.mark.asyncio
async def test_state_changes_during_check(context):

    storage, entry, checker, maintenance = context

    async def check(tunnel_id):

        entry.state_machine.begin_close()

        return False

    checker.check.side_effect = check

    await maintenance.run_once()

    assert entry.state == TunnelState.CLOSING

    assert maintenance.get_status(
        entry.tunnel_id
    ) is None


@pytest.mark.parametrize(
    "threshold",
    [0, -1, True, 1.5, None],
)
def test_invalid_failure_threshold(
    context,
    threshold,
):

    storage, entry, checker, maintenance = context

    with pytest.raises(TunnelMaintenanceError):

        TunnelMaintenance(
            storage=storage,
            health_checker=checker,
            failure_threshold=threshold,
        )


@pytest.mark.parametrize(
    "limit",
    [0, -1, True, 1.5, None],
)
def test_invalid_parallel_limit(
    context,
    limit,
):

    storage, entry, checker, maintenance = context

    with pytest.raises(TunnelMaintenanceError):

        TunnelMaintenance(
            storage=storage,
            health_checker=checker,
            max_parallel_checks=limit,
        )


def test_storage_mismatch(context):

    storage, entry, checker, maintenance = context

    another_storage = TunnelStorage(
        SOURCE
    )

    with pytest.raises(TunnelMaintenanceError):

        TunnelMaintenance(
            storage=another_storage,
            health_checker=checker,
        )