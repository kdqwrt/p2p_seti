import asyncio
import secrets

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from p2p.tunnel.e2e import E2EError, E2ESession
from p2p.tunnel.models import TunnelState

from p2p.tunnel.recovery import (
    TunnelRecovery,
    TunnelRecoveryController,
    TunnelRecoveryError,
)

from test_tunnel_recovery import selected
from test_tunnel_rebuilding import context


pytestmark = pytest.mark.asyncio


def make_session(tunnel_id):

    return E2ESession(
        tunnel_id=tunnel_id,
        transcript=secrets.token_bytes(32),
        material=secrets.token_bytes(136),
        is_source=True,
    )


@pytest.fixture
def secure_context(context):

    sessions = {}

    async def establish(tunnel_id):

        session = make_session(tunnel_id)

        sessions[tunnel_id] = session

        return session

    def check(tunnel_id):

        session = sessions.get(tunnel_id)

        return (
            session is not None
            and not session.closed
        )

    async def close(tunnel_id):

        session = sessions.pop(
            tunnel_id,
            None,
        )

        if session is not None:
            session.close()

        return True

    establish_callback = AsyncMock(
        side_effect=establish
    )

    check_callback = Mock(
        side_effect=check
    )

    close_callback = AsyncMock(
        side_effect=close
    )

    recovery = TunnelRecovery(
        storage=context.storage,
        manager=context.manager,
        detector=context.detector,
        establish_e2e=establish_callback,
        check_e2e=check_callback,
        close_tunnel=close_callback,
    )

    controller = TunnelRecoveryController(
        recovery=recovery,
        max_attempts=3,
        retry_interval=5.0,
    )

    return SimpleNamespace(
        base=context,
        storage=context.storage,
        original_id=context.original.tunnel_id,
        recovery=recovery,
        controller=controller,
        sessions=sessions,
        establish=establish_callback,
        check=check_callback,
        close=close_callback,
    )


def assert_replacement_removed(ctx):

    assert ctx.close.await_count == 1

    replacement_id = (
        ctx.close.await_args.args[0]
    )

    assert replacement_id != ctx.original_id

    assert ctx.storage.get(
        replacement_id
    ) is None

    assert (
        ctx.base.original_entry.state
        == TunnelState.DEGRADED
    )

    assert not ctx.recovery.is_recovering(
        ctx.original_id
    )


async def test_successful_e2e_recovery(
    secure_context,
):

    ctx = secure_context

    result = await ctx.recovery.recover_once(
        ctx.original_id
    )

    assert result.new_tunnel_id != ctx.original_id

    assert ctx.storage.require(
        result.new_tunnel_id
    ).is_active

    assert ctx.check(result.new_tunnel_id)

    ctx.establish.assert_awaited_once_with(
        result.new_tunnel_id
    )

    ctx.close.assert_not_awaited()


async def test_new_session_has_new_tunnel_id(
    secure_context,
):

    ctx = secure_context

    old_session = make_session(
        ctx.original_id
    )

    ctx.sessions[ctx.original_id] = old_session

    result = await ctx.recovery.recover_once(
        ctx.original_id
    )

    new_session = ctx.sessions[
        result.new_tunnel_id
    ]

    assert new_session is not old_session

    assert new_session.tunnel_id != (
        old_session.tunnel_id
    )

    assert new_session.transcript != (
        old_session.transcript
    )


async def test_new_session_counters_start_at_zero(
    secure_context,
):

    ctx = secure_context

    result = await ctx.recovery.recover_once(
        ctx.original_id
    )

    session = ctx.sessions[
        result.new_tunnel_id
    ]

    assert session.send_counter == 0

    assert session.recv_counter == 0

    assert not session.closed


async def test_original_preserved_after_e2e_success(
    secure_context,
):

    ctx = secure_context

    await ctx.recovery.recover_once(
        ctx.original_id
    )

    assert ctx.storage.get(
        ctx.original_id
    ) is ctx.base.original_entry

    assert (
        ctx.base.original_entry.state
        == TunnelState.DEGRADED
    )


async def test_replacement_active_before_handshake(
    secure_context,
):

    ctx = secure_context

    original_establish = (
        ctx.establish.side_effect
    )

    async def establish(tunnel_id):

        assert ctx.storage.require(
            tunnel_id
        ).is_active

        assert (
            ctx.base.original_entry.state
            == TunnelState.DEGRADED
        )

        return await original_establish(
            tunnel_id
        )

    ctx.establish.side_effect = establish

    result = await ctx.recovery.recover_once(
        ctx.original_id
    )

    assert ctx.check(result.new_tunnel_id)


@pytest.mark.parametrize(
    "error_type",
    [E2EError, TimeoutError, OSError],
)
async def test_handshake_failure(
    secure_context,
    error_type,
):

    ctx = secure_context

    ctx.establish.side_effect = error_type(
        "Test handshake failure"
    )

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement E2E establishment failed",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_invalid_session_type(
    secure_context,
):

    ctx = secure_context

    ctx.establish.side_effect = None

    ctx.establish.return_value = None

    with pytest.raises(
        TunnelRecoveryError,
        match="Invalid replacement E2E session",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_wrong_session_tunnel_id(
    secure_context,
):

    ctx = secure_context

    ctx.establish.side_effect = None

    ctx.establish.return_value = make_session(
        ctx.original_id
    )

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement E2E TunnelID mismatch",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_closed_session_rejected(
    secure_context,
):

    ctx = secure_context

    async def establish(tunnel_id):

        session = make_session(tunnel_id)

        session.close()

        return session

    ctx.establish.side_effect = establish

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement E2E session is closed",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_unconfirmed_session_rejected(
    secure_context,
):

    ctx = secure_context

    ctx.check.side_effect = None

    ctx.check.return_value = False

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement E2E session is not established",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_existing_session_rejected(
    secure_context,
):

    ctx = secure_context

    ctx.check.side_effect = None

    ctx.check.return_value = True

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement already has an E2E session",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    ctx.establish.assert_not_awaited()

    assert_replacement_removed(ctx)


async def test_replacement_degraded_during_handshake(
    secure_context,
):

    ctx = secure_context

    async def establish(tunnel_id):

        entry = ctx.storage.require(
            tunnel_id
        )

        entry.state_machine.mark_degraded()

        return make_session(tunnel_id)

    ctx.establish.side_effect = establish

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement became inactive",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_replacement_expires_during_handshake(
    secure_context,
):

    ctx = secure_context

    async def establish(tunnel_id):

        entry = ctx.storage.require(
            tunnel_id
        )

        entry.state_machine.expire(
            now=entry.tunnel.expires_at + 1
        )

        return make_session(tunnel_id)

    ctx.establish.side_effect = establish

    with pytest.raises(
        TunnelRecoveryError,
        match="Replacement became inactive",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_original_closed_during_handshake(
    secure_context,
):

    ctx = secure_context

    original_establish = (
        ctx.establish.side_effect
    )

    async def establish(tunnel_id):

        ctx.base.original_entry.state_machine.begin_close()

        return await original_establish(
            tunnel_id
        )

    ctx.establish.side_effect = establish

    with pytest.raises(
        TunnelRecoveryError,
        match="Tunnel is not degraded",
    ):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    replacement_id = (
        ctx.close.await_args.args[0]
    )

    assert ctx.storage.get(
        replacement_id
    ) is None

    assert replacement_id not in ctx.sessions

    assert not ctx.recovery.is_recovering(
        ctx.original_id
    )


async def test_cancellation_during_handshake(
    secure_context,
):

    ctx = secure_context

    started = asyncio.Event()

    async def establish(tunnel_id):

        started.set()

        await asyncio.sleep(10)

    ctx.establish.side_effect = establish

    task = asyncio.create_task(
        ctx.recovery.recover_once(
            ctx.original_id
        )
    )

    await asyncio.wait_for(
        started.wait(),
        timeout=2.0,
    )

    task.cancel()

    with pytest.raises(asyncio.CancelledError):

        await task

    assert_replacement_removed(ctx)


async def test_parallel_recovery_during_handshake(
    secure_context,
):

    ctx = secure_context

    started = asyncio.Event()

    release = asyncio.Event()

    original_establish = (
        ctx.establish.side_effect
    )

    async def establish(tunnel_id):

        started.set()

        await release.wait()

        return await original_establish(
            tunnel_id
        )

    ctx.establish.side_effect = establish

    task = asyncio.create_task(
        ctx.recovery.recover_once(
            ctx.original_id
        )
    )

    try:

        await asyncio.wait_for(
            started.wait(),
            timeout=2.0,
        )

        assert ctx.recovery.is_recovering(
            ctx.original_id
        )

        with pytest.raises(
            TunnelRecoveryError,
            match="Recovery already in progress",
        ):

            await ctx.recovery.recover_once(
                ctx.original_id
            )

    finally:

        release.set()

        await task


async def test_remote_close_failure(
    secure_context,
):

    ctx = secure_context

    ctx.establish.side_effect = E2EError(
        "Handshake failed"
    )

    ctx.close.side_effect = OSError(
        "Remote node unavailable"
    )

    with pytest.raises(TunnelRecoveryError):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_remote_close_not_confirmed(
    secure_context,
):

    ctx = secure_context

    ctx.establish.side_effect = E2EError(
        "Handshake failed"
    )

    ctx.close.side_effect = None

    ctx.close.return_value = False

    with pytest.raises(TunnelRecoveryError):

        await ctx.recovery.recover_once(
            ctx.original_id
        )

    assert_replacement_removed(ctx)


async def test_e2e_failure_counts_as_failed_attempt(
    secure_context,
):

    ctx = secure_context

    ctx.establish.side_effect = E2EError(
        "Handshake failed"
    )

    result = await ctx.controller.attempt(
        ctx.original_id
    )

    assert result is None

    status = ctx.controller.get_status(
        ctx.original_id
    )

    assert status.attempts == 1

    assert status.failures == 1

    assert status.replacement_id is None

    assert not status.exhausted

    assert_replacement_removed(ctx)


async def test_success_after_e2e_failure(
    secure_context,
):

    ctx = secure_context

    original_establish = (
        ctx.establish.side_effect
    )

    ctx.establish.side_effect = E2EError(
        "Temporary handshake failure"
    )

    assert await ctx.controller.attempt(
        ctx.original_id
    ) is None

    failed_id = (
        ctx.close.await_args.args[0]
    )

    status = ctx.controller.get_status(
        ctx.original_id
    )

    status.next_attempt_at = 0

    ctx.establish.side_effect = (
        original_establish
    )

    result = await ctx.controller.attempt(
        ctx.original_id
    )

    assert result is not None

    assert result.new_tunnel_id != failed_id

    assert status.attempts == 2

    assert status.failures == 1

    assert status.replacement_id == (
        result.new_tunnel_id
    )

    assert ctx.check(result.new_tunnel_id)


async def test_e2e_failures_exhaust_attempt_limit(
    secure_context,
):

    ctx = secure_context

    ctx.establish.side_effect = E2EError(
        "Permanent handshake failure"
    )

    for _ in range(3):

        assert await ctx.controller.attempt(
            ctx.original_id
        ) is None

        status = ctx.controller.get_status(
            ctx.original_id
        )

        status.next_attempt_at = 0

    assert status.attempts == 3

    assert status.failures == 3

    assert status.exhausted

    assert status.replacement_id is None

    assert not ctx.controller.can_attempt(
        ctx.original_id
    )

    assert await ctx.controller.attempt(
        ctx.original_id
    ) is None

    assert ctx.establish.await_count == 3

    assert ctx.close.await_count == 3

    replacement_ids = {
        call.args[0]
        for call in ctx.close.await_args_list
    }

    assert len(replacement_ids) == 3

    for tunnel_id in replacement_ids:

        assert ctx.storage.get(
            tunnel_id
        ) is None


async def test_success_prevents_another_handshake(
    secure_context,
):

    ctx = secure_context

    result = await ctx.controller.attempt(
        ctx.original_id
    )

    assert result is not None

    assert not ctx.controller.can_attempt(
        ctx.original_id
    )

    assert await ctx.controller.attempt(
        ctx.original_id
    ) is None

    assert ctx.establish.await_count == 1


@pytest.mark.parametrize(
    "missing_callback",
    [
        "establish_e2e",
        "check_e2e",
        "close_tunnel",
    ],
)
async def test_incomplete_callbacks_rejected(
    secure_context,
    missing_callback,
):

    ctx = secure_context

    callbacks = {
        "establish_e2e": ctx.establish,
        "check_e2e": ctx.check,
        "close_tunnel": ctx.close,
    }

    callbacks[missing_callback] = None

    with pytest.raises(
        TunnelRecoveryError,
        match="All E2E recovery callbacks are required",
    ):

        TunnelRecovery(
            storage=ctx.storage,
            manager=ctx.base.manager,
            detector=ctx.base.detector,
            **callbacks,
        )
