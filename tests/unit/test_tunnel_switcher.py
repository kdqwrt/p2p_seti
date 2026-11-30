import asyncio

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio
from p2p.tunnel.models import Tunnel, TunnelState

from p2p.tunnel.recovery import TunnelRecoveryResult

from p2p.tunnel.app_manager import MessageRetryResult

from p2p.tunnel.switcher import (
    TunnelSwitcher,
    TunnelSwitchError,
    TunnelReplacement,
)

from test_tunnel_recovery import selected, make_contact

from test_tunnel_rebuilding import context, activate

from test_tunnel_recovery_e2e import secure_context


pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def switch_context(secure_context):

    ctx = secure_context

    result = await ctx.recovery.recover_once(
        ctx.original_id
    )

    storage = ctx.storage

    new_id = result.new_tunnel_id

    old_id = result.old_tunnel_id

    manager = ctx.base.manager

    def get_route(tunnel_id):

        entry = storage.get(tunnel_id)

        if entry is None:
            return None

        return SimpleNamespace(
            route=entry.tunnel.route
        )

    manager.get_selected_route.side_effect = get_route

    async def close(tunnel_id, *, reason):

        entry = storage.require(tunnel_id)

        entry.state_machine.begin_close(reason)

        entry.state_machine.finish_close(reason)

        storage.remove(tunnel_id)

        return True

    closer = SimpleNamespace(
        storage=storage,
        close_tunnel=AsyncMock(
            side_effect=close
        ),
    )

    app_manager = SimpleNamespace(
        storage=storage,
        cleanup=Mock(),
        is_retrying=Mock(return_value=False),
        wait_pending_messages=AsyncMock(
            return_value=True,
        ),
        has_unconfirmed_messages=Mock(
            return_value=False,
        ),
        retry_all_unconfirmed=AsyncMock(
            return_value=MessageRetryResult(
                tunnel_id=new_id,
                delivered_ids=(),
                failed_ids=(),
                skipped_ids=(),
            )
        ),
    )

    switcher = TunnelSwitcher(
        storage=storage,
        manager=manager,
        closer=closer,
        app_manager=app_manager,
        check_e2e=ctx.check,
    )

    return SimpleNamespace(
        secure=ctx,
        storage=storage,
        manager=manager,
        closer=closer,
        app=app_manager,
        switcher=switcher,
        result=result,
        old_id=old_id,
        new_id=new_id,
        new_entry=storage.require(new_id),
        destination=result.new_tunnel.route.destination_node_id,
    )


async def test_successful_switch(switch_context):

    ctx = switch_context

    result = await ctx.switcher.switch(ctx.result)

    assert result.old_tunnel_id == ctx.old_id

    assert result.new_tunnel_id == ctx.new_id

    assert result.remote_close_confirmed

    assert result.retry_error is None

    assert result.retry_result.all_delivered

    assert ctx.storage.require(ctx.new_id).is_active


async def test_original_tunnel_removed(switch_context):

    ctx = switch_context

    await ctx.switcher.switch(ctx.result)

    assert ctx.storage.get(ctx.old_id) is None

    assert (
        ctx.secure.base.original_entry.state
        == TunnelState.DEAD
    )

    ctx.closer.close_tunnel.assert_awaited_once_with(
        ctx.old_id,
        reason="tunnel_replaced",
    )


async def test_replacement_mapping(switch_context):

    ctx = switch_context

    await ctx.switcher.switch(ctx.result)

    replacement = ctx.switcher.get_replacement(
        ctx.old_id
    )

    assert replacement.old_tunnel_id == ctx.old_id

    assert replacement.new_tunnel_id == ctx.new_id

    assert replacement.destination_node_id == (
        ctx.destination
    )


async def test_resolve_old_tunnel_id(switch_context):

    ctx = switch_context

    await ctx.switcher.switch(ctx.result)

    assert ctx.switcher.resolve_tunnel_id(
        ctx.old_id
    ) == ctx.new_id

    assert ctx.switcher.get_active_replacement(
        ctx.old_id
    ) == ctx.new_id


async def test_unknown_tunnel_id(switch_context):

    ctx = switch_context

    unknown = b"\xff" * 16

    assert ctx.switcher.resolve_tunnel_id(
        unknown
    ) == unknown

    assert ctx.switcher.get_active_replacement(
        unknown
    ) is None


async def test_retry_uses_new_tunnel(switch_context):

    ctx = switch_context

    await ctx.switcher.switch(ctx.result)

    ctx.app.retry_all_unconfirmed.assert_awaited_once_with(
        ctx.new_id,
        batch_size=100,
        max_batches=10,
    )


async def test_mapping_exists_before_close(switch_context):

    ctx = switch_context

    original_close = (
        ctx.closer.close_tunnel.side_effect
    )

    async def close(tunnel_id, *, reason):

        assert ctx.switcher.resolve_tunnel_id(
            ctx.old_id
        ) == ctx.new_id

        return await original_close(
            tunnel_id,
            reason=reason,
        )

    ctx.closer.close_tunnel.side_effect = close

    await ctx.switcher.switch(ctx.result)


async def test_old_tunnel_closed_before_retry(switch_context):

    ctx = switch_context

    async def retry(tunnel_id, *, batch_size, max_batches):

        assert ctx.storage.get(ctx.old_id) is None

        assert ctx.storage.require(tunnel_id).is_active

        return MessageRetryResult(
            tunnel_id=tunnel_id,
            delivered_ids=(),
            failed_ids=(),
            skipped_ids=(),
        )

    ctx.app.retry_all_unconfirmed.side_effect = retry

    await ctx.switcher.switch(ctx.result)


async def test_remote_close_not_confirmed(switch_context):

    ctx = switch_context

    original_close = (
        ctx.closer.close_tunnel.side_effect
    )

    async def close(tunnel_id, *, reason):

        await original_close(
            tunnel_id,
            reason=reason,
        )

        return False

    ctx.closer.close_tunnel.side_effect = close

    result = await ctx.switcher.switch(ctx.result)

    assert not result.remote_close_confirmed

    assert ctx.storage.get(ctx.old_id) is None

    assert result.retry_error is None

    ctx.app.retry_all_unconfirmed.assert_awaited_once()


async def test_remote_close_error(switch_context):

    ctx = switch_context

    original_close = (
        ctx.closer.close_tunnel.side_effect
    )

    async def close(tunnel_id, *, reason):

        await original_close(
            tunnel_id,
            reason=reason,
        )

        raise OSError("Remote relay unavailable")

    ctx.closer.close_tunnel.side_effect = close

    result = await ctx.switcher.switch(ctx.result)

    assert not result.remote_close_confirmed

    assert result.retry_error is None

    ctx.app.retry_all_unconfirmed.assert_awaited_once()


async def test_missing_e2e_rejected(switch_context):

    ctx = switch_context

    ctx.secure.sessions[ctx.new_id].close()

    with pytest.raises(
        TunnelSwitchError,
        match="Replacement E2E session is not established",
    ):

        await ctx.switcher.switch(ctx.result)

    assert ctx.switcher.get_replacement(
        ctx.old_id
    ) is None

    ctx.closer.close_tunnel.assert_not_awaited()

    ctx.app.retry_all_unconfirmed.assert_not_awaited()


async def test_inactive_replacement_rejected(switch_context):

    ctx = switch_context

    ctx.new_entry.state_machine.mark_degraded()

    with pytest.raises(
        TunnelSwitchError,
        match="Replacement tunnel is not active",
    ):

        await ctx.switcher.switch(ctx.result)


async def test_missing_replacement_route(switch_context):

    ctx = switch_context

    ctx.manager.get_selected_route.side_effect = None

    ctx.manager.get_selected_route.return_value = None

    with pytest.raises(
        TunnelSwitchError,
        match="Replacement route unavailable",
    ):

        await ctx.switcher.switch(ctx.result)


async def test_wrong_destination_rejected(switch_context):

    ctx = switch_context

    other = make_contact(9300)

    route = replace(
        ctx.result.new_tunnel.route,
        destination_node_id=other.node_id,
    )

    entry = ctx.storage.add(
        Tunnel(route=route)
    )

    activate(entry)

    result = TunnelRecoveryResult(
        old_tunnel_id=ctx.old_id,
        new_tunnel=entry.tunnel,
        diagnosis=ctx.result.diagnosis,
    )

    with pytest.raises(
        TunnelSwitchError,
        match="Replacement destination mismatch",
    ):

        await ctx.switcher.switch(result)


async def test_failed_relay_rejected(switch_context):

    ctx = switch_context

    entry = ctx.storage.add(
        Tunnel(
            route=ctx.secure.base.original.route
        )
    )

    activate(entry)

    result = TunnelRecoveryResult(
        old_tunnel_id=ctx.old_id,
        new_tunnel=entry.tunnel,
        diagnosis=ctx.result.diagnosis,
    )

    with pytest.raises(
        TunnelSwitchError,
        match="Replacement contains unavailable relay",
    ):

        await ctx.switcher.switch(result)


async def test_same_tunnel_id_rejected(switch_context):

    ctx = switch_context

    result = TunnelRecoveryResult(
        old_tunnel_id=ctx.old_id,
        new_tunnel=ctx.secure.base.original_entry.tunnel,
        diagnosis=ctx.result.diagnosis,
    )

    with pytest.raises(
        TunnelSwitchError,
        match="Replacement must have a new TunnelID",
    ):

        await ctx.switcher.switch(result)


async def test_duplicate_switch_rejected(switch_context):

    ctx = switch_context

    await ctx.switcher.switch(ctx.result)

    with pytest.raises(
        TunnelSwitchError,
        match="Tunnel has already been replaced",
    ):

        await ctx.switcher.switch(ctx.result)

    assert ctx.closer.close_tunnel.await_count == 1

    assert ctx.app.retry_all_unconfirmed.await_count == 1


async def test_parallel_switch_rejected(switch_context):

    ctx = switch_context

    started = asyncio.Event()

    release = asyncio.Event()

    original_close = (
        ctx.closer.close_tunnel.side_effect
    )

    async def close(tunnel_id, *, reason):

        started.set()

        await release.wait()

        return await original_close(
            tunnel_id,
            reason=reason,
        )

    ctx.closer.close_tunnel.side_effect = close

    task = asyncio.create_task(
        ctx.switcher.switch(ctx.result)
    )

    try:

        await asyncio.wait_for(
            started.wait(),
            timeout=2,
        )

        assert ctx.switcher.is_switching(ctx.old_id)

        with pytest.raises(TunnelSwitchError):

            await ctx.switcher.switch(ctx.result)

    finally:

        release.set()

        await task

    assert not ctx.switcher.is_switching(ctx.old_id)


async def test_existing_retry_blocks_switch(switch_context):

    ctx = switch_context

    ctx.app.is_retrying.return_value = True

    with pytest.raises(
        TunnelSwitchError,
        match="Message retry already in progress",
    ):

        await ctx.switcher.switch(ctx.result)

    ctx.closer.close_tunnel.assert_not_awaited()

    assert ctx.switcher.get_replacement(
        ctx.old_id
    ) is None


async def test_retry_error_preserves_mapping(switch_context):

    ctx = switch_context

    ctx.app.retry_all_unconfirmed.side_effect = (
        OSError("Transmission failed")
    )

    result = await ctx.switcher.switch(ctx.result)

    assert result.retry_result is None

    assert result.retry_error == "OSError"

    assert ctx.switcher.resolve_tunnel_id(
        ctx.old_id
    ) == ctx.new_id


async def test_failed_messages_reported(switch_context):

    ctx = switch_context

    failed_id = b"\x01" * 16

    skipped_id = b"\x02" * 16

    ctx.app.retry_all_unconfirmed.return_value = (
        MessageRetryResult(
            tunnel_id=ctx.new_id,
            delivered_ids=(),
            failed_ids=(failed_id,),
            skipped_ids=(skipped_id,),
        )
    )

    result = await ctx.switcher.switch(ctx.result)

    assert result.retry_result.failed_count == 1

    assert result.retry_result.skipped_count == 1

    assert not result.retry_result.all_delivered


async def test_replacement_fails_during_close(switch_context):

    ctx = switch_context

    original_close = (
        ctx.closer.close_tunnel.side_effect
    )

    async def close(tunnel_id, *, reason):

        await original_close(
            tunnel_id,
            reason=reason,
        )

        ctx.new_entry.state_machine.mark_degraded()

        return True

    ctx.closer.close_tunnel.side_effect = close

    result = await ctx.switcher.switch(ctx.result)

    assert result.retry_error == (
        "Replacement tunnel is not ready"
    )

    assert ctx.switcher.get_active_replacement(
        ctx.old_id
    ) is None

    ctx.app.retry_all_unconfirmed.assert_not_awaited()


async def test_cancellation_releases_switch_flag(switch_context):

    ctx = switch_context

    started = asyncio.Event()

    async def retry(tunnel_id, *, batch_size, max_batches):

        started.set()

        await asyncio.sleep(10)

    ctx.app.retry_all_unconfirmed.side_effect = retry

    task = asyncio.create_task(
        ctx.switcher.switch(ctx.result)
    )

    try:
        await asyncio.wait_for(
            started.wait(),
            timeout=2,
        )
    finally:
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

    assert not ctx.switcher.is_switching(ctx.old_id)

    assert ctx.destination not in (
        ctx.switcher._switching_peers
    )

    assert ctx.switcher.resolve_tunnel_id(
        ctx.old_id
    ) == ctx.new_id


async def test_replacement_chain(switch_context):

    ctx = switch_context

    await ctx.switcher.switch(ctx.result)

    ctx.new_entry.state_machine.mark_degraded()

    third_entry = ctx.storage.add(
        Tunnel(
            route=ctx.new_entry.tunnel.route
        )
    )

    activate(third_entry)

    third_id = third_entry.tunnel_id

    await ctx.secure.establish(third_id)

    result = TunnelRecoveryResult(
        old_tunnel_id=ctx.new_id,
        new_tunnel=third_entry.tunnel,
        diagnosis=ctx.result.diagnosis,
    )

    ctx.app.retry_all_unconfirmed.return_value = (
        MessageRetryResult(
            tunnel_id=third_id,
            delivered_ids=(),
            failed_ids=(),
            skipped_ids=(),
        )
    )

    await ctx.switcher.switch(result)

    assert ctx.switcher.resolve_tunnel_id(
        ctx.old_id
    ) == third_id

    assert ctx.switcher.resolve_tunnel_id(
        ctx.new_id
    ) == third_id

    assert ctx.switcher.get_active_replacement(
        ctx.old_id
    ) == third_id


async def test_history_limit(switch_context):

    ctx = switch_context

    ctx.switcher.replacement_history_limit = 2

    for number in range(1, 4):

        ctx.switcher._remember_replacement(
            TunnelReplacement(
                old_tunnel_id=number.to_bytes(16, "big"),
                new_tunnel_id=(number + 10).to_bytes(16, "big"),
                destination_node_id=ctx.destination,
                switched_at=float(number),
            )
        )

    assert len(ctx.switcher._replacements) == 2

    assert ctx.switcher.get_replacement(
        (1).to_bytes(16, "big")
    ) is None


async def test_replacement_cycle_rejected(switch_context):

    ctx = switch_context

    first = b"\x01" * 16

    second = b"\x02" * 16

    ctx.switcher._remember_replacement(
        TunnelReplacement(
            old_tunnel_id=first,
            new_tunnel_id=second,
            destination_node_id=ctx.destination,
            switched_at=1.0,
        )
    )

    ctx.switcher._remember_replacement(
        TunnelReplacement(
            old_tunnel_id=second,
            new_tunnel_id=first,
            destination_node_id=ctx.destination,
            switched_at=2.0,
        )
    )

    with pytest.raises(
        TunnelSwitchError,
        match="Tunnel replacement cycle",
    ):

        ctx.switcher.resolve_tunnel_id(first)


@pytest.mark.parametrize(
    "limit",
    [0, -1, True, 10001, 1.5],
)
async def test_invalid_retry_limit(
    switch_context,
    limit,
):

    ctx = switch_context

    with pytest.raises(
        TunnelSwitchError,
        match="Invalid message retry limit",
    ):

        TunnelSwitcher(
            storage=ctx.storage,
            manager=ctx.manager,
            closer=ctx.closer,
            app_manager=ctx.app,
            check_e2e=ctx.secure.check,
            retry_limit=limit,
        )


