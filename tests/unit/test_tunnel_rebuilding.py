import asyncio

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.storage import TunnelStorage

from p2p.tunnel.manager import TunnelBuildError

from p2p.tunnel.recovery import (
    RouteDiagnosis,
    TunnelRecovery,
    TunnelRecoveryError,
)

from test_tunnel_recovery import (
    selected,
    make_contact,
)


pytestmark = pytest.mark.asyncio


def activate(entry):

    machine = entry.state_machine

    for node_id in machine.required_confirmations:

        machine.confirm_node(
            node_id
        )

    machine.activate()


@pytest.fixture
def context(selected):

    storage = TunnelStorage(
        selected.source.node_id
    )

    original = Tunnel(
        route=selected.route
    )

    original_entry = storage.add(
        original
    )

    activate(original_entry)

    original_entry.state_machine.mark_degraded()

    failed_relay = selected.relays[1].node_id

    reserve = make_contact(9200)

    replacement_route = TunnelRoute(
        source_node_id=selected.source.node_id,

        relay_node_ids=(
            selected.relays[0].node_id,
            reserve.node_id,
            selected.relays[2].node_id,
        ),

        destination_node_id=(
            selected.destination.node_id
        ),
    )

    diagnosis = RouteDiagnosis(
        available_relays=(
            selected.relays[0].node_id,
            selected.relays[2].node_id,
        ),
        unavailable_relays=(failed_relay,),
        destination_available=True,
    )

    detector = SimpleNamespace(
        diagnose=AsyncMock(
            return_value=diagnosis
        )
    )

    async def build(
        destination_node_id,
        *,
        excluded_node_ids=None,
    ):

        tunnel = Tunnel(
            route=replacement_route
        )

        entry = storage.add(tunnel)

        activate(entry)

        return entry.tunnel

    manager = SimpleNamespace(
        storage=storage,

        get_selected_route=Mock(
            return_value=selected
        ),

        build_tunnel=AsyncMock(
            side_effect=build
        ),

        cleanup_routes=Mock(),
    )

    recovery = TunnelRecovery(
        storage=storage,
        manager=manager,
        detector=detector,
    )

    return SimpleNamespace(
        storage=storage,
        original=original,
        original_entry=original_entry,
        replacement_route=replacement_route,
        failed_relay=failed_relay,
        diagnosis=diagnosis,
        detector=detector,
        manager=manager,
        recovery=recovery,
        selected=selected,
    )


async def test_successful_recovery(context):

    result = await context.recovery.recover_once(
        context.original.tunnel_id
    )

    assert result.old_tunnel_id == (
        context.original.tunnel_id
    )

    assert result.new_tunnel_id != (
        context.original.tunnel_id
    )

    entry = context.storage.require(
        result.new_tunnel_id
    )

    assert entry.is_active


async def test_failed_relay_excluded(context):

    result = await context.recovery.recover_once(
        context.original.tunnel_id
    )

    assert context.failed_relay not in (
        result.new_tunnel.route.relay_node_ids
    )

    context.manager.build_tunnel.assert_awaited_once_with(
        context.selected.destination.node_id,
        excluded_node_ids={
            context.failed_relay
        },
    )


async def test_destination_preserved(context):

    result = await context.recovery.recover_once(
        context.original.tunnel_id
    )

    assert (
        result.new_tunnel.route.destination_node_id
        == context.original.route.destination_node_id
    )


async def test_source_preserved(context):

    result = await context.recovery.recover_once(
        context.original.tunnel_id
    )

    assert (
        result.new_tunnel.route.source_node_id
        == context.original.route.source_node_id
    )


async def test_three_relays_preserved(context):

    result = await context.recovery.recover_once(
        context.original.tunnel_id
    )

    assert result.new_tunnel.route.relay_count == 3

    assert result.new_tunnel.route.hop_count == 4


async def test_original_preserved(context):

    await context.recovery.recover_once(
        context.original.tunnel_id
    )

    assert context.storage.get(
        context.original.tunnel_id
    ) is context.original_entry

    assert (
        context.original_entry.state
        == TunnelState.DEGRADED
    )


async def test_destination_unavailable(context):

    context.detector.diagnose.return_value = (
        RouteDiagnosis(
            available_relays=(),
            unavailable_relays=(
                context.failed_relay,
            ),
            destination_available=False,
        )
    )

    with pytest.raises(
        TunnelRecoveryError,
        match="Destination unavailable",
    ):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    context.manager.build_tunnel.assert_not_awaited()


async def test_missing_original_route(context):

    context.manager.get_selected_route.return_value = None

    with pytest.raises(
        TunnelRecoveryError,
        match="Original route not found",
    ):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    context.detector.diagnose.assert_not_awaited()


async def test_unknown_tunnel(context):

    with pytest.raises(
        TunnelRecoveryError,
        match="Tunnel not found",
    ):

        await context.recovery.recover_once(
            b"\xff" * 16
        )


async def test_active_tunnel_not_recovered(context):

    tunnel = Tunnel(
        route=context.selected.route
    )

    entry = context.storage.add(
        tunnel
    )

    activate(entry)

    with pytest.raises(
        TunnelRecoveryError,
        match="Tunnel is not degraded",
    ):

        await context.recovery.recover_once(
            tunnel.tunnel_id
        )


async def test_build_failure(context):

    context.manager.build_tunnel.side_effect = (
        TunnelBuildError(
            "RELAY_UNAVAILABLE",
            "Test failure",
        )
    )

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement tunnel build failed",
    ):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    assert (
        context.original_entry.state
        == TunnelState.DEGRADED
    )


async def test_recovery_flag_cleared_after_success(
    context,
):

    await context.recovery.recover_once(
        context.original.tunnel_id
    )

    assert not context.recovery.is_recovering(
        context.original.tunnel_id
    )


async def test_recovery_flag_cleared_after_failure(
    context,
):

    context.manager.get_selected_route.return_value = None

    with pytest.raises(TunnelRecoveryError):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    assert not context.recovery.is_recovering(
        context.original.tunnel_id
    )


async def test_parallel_recovery_rejected(context):

    started = asyncio.Event()

    release = asyncio.Event()

    async def diagnose(selected_route):

        started.set()

        await release.wait()

        return context.diagnosis

    context.detector.diagnose.side_effect = diagnose

    task = asyncio.create_task(
        context.recovery.recover_once(
            context.original.tunnel_id
        )
    )

    try:

        await started.wait()

        assert context.recovery.is_recovering(
            context.original.tunnel_id
        )

        with pytest.raises(
            TunnelRecoveryError,
            match="Recovery already in progress",
        ):

            await context.recovery.recover_once(
                context.original.tunnel_id
            )

    finally:

        release.set()

        await task


async def test_recovery_cancellation(context):

    started = asyncio.Event()

    async def diagnose(selected_route):

        started.set()

        await asyncio.sleep(10)

    context.detector.diagnose.side_effect = diagnose

    task = asyncio.create_task(
        context.recovery.recover_once(
            context.original.tunnel_id
        )
    )

    await started.wait()

    task.cancel()

    with pytest.raises(asyncio.CancelledError):

        await task

    assert not context.recovery.is_recovering(
        context.original.tunnel_id
    )

    assert (
        context.original_entry.state
        == TunnelState.DEGRADED
    )


async def test_original_closed_during_diagnosis(
    context,
):

    async def diagnose(selected_route):

        context.original_entry.state_machine.begin_close()

        return context.diagnosis

    context.detector.diagnose.side_effect = diagnose

    with pytest.raises(
        TunnelRecoveryError,
        match="Tunnel is not degraded",
    ):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    context.manager.build_tunnel.assert_not_awaited()


async def test_replacement_contains_failed_relay(
    context,
):

    replacement = Tunnel(
        route=context.original.route
    )

    entry = context.storage.add(
        replacement
    )

    activate(entry)

    context.manager.build_tunnel.side_effect = None

    context.manager.build_tunnel.return_value = (
        entry.tunnel
    )

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement contains unavailable relay",
    ):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    assert context.storage.get(
        replacement.tunnel_id
    ) is None

    assert entry.state == TunnelState.DEAD


async def test_replacement_not_active(context):

    replacement = Tunnel(
        route=context.replacement_route
    )

    entry = context.storage.add(
        replacement
    )

    context.manager.build_tunnel.side_effect = None

    context.manager.build_tunnel.return_value = (
        entry.tunnel
    )

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement tunnel is not active",
    ):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    assert context.storage.get(
        replacement.tunnel_id
    ) is None


async def test_original_closed_during_build(context):

    replacement = Tunnel(
        route=context.replacement_route
    )

    async def build(*args, **kwargs):

        entry = context.storage.add(
            replacement
        )

        activate(entry)

        context.original_entry.state_machine.begin_close()

        return entry.tunnel

    context.manager.build_tunnel.side_effect = build

    with pytest.raises(
        TunnelRecoveryError,
        match="Tunnel is not degraded",
    ):

        await context.recovery.recover_once(
            context.original.tunnel_id
        )

    assert context.storage.get(
        replacement.tunnel_id
    ) is None


async def test_storage_mismatch(context):

    another_storage = TunnelStorage(
        context.selected.source.node_id
    )

    with pytest.raises(
        TunnelRecoveryError,
        match="Tunnel manager storage mismatch",
    ):

        TunnelRecovery(
            storage=another_storage,
            manager=context.manager,
            detector=context.detector,
        )