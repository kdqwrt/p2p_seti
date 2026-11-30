import asyncio

from unittest.mock import AsyncMock

import pytest

from p2p.tunnel.recovery import (
    TunnelRecoveryController,
    TunnelRecoveryError,
)

from p2p.tunnel.models import TunnelState

from test_tunnel_recovery import selected

from test_tunnel_rebuilding import context


pytestmark = pytest.mark.asyncio


@pytest.fixture
def controller(context):

    return TunnelRecoveryController(
        recovery=context.recovery,
        max_attempts=3,
        retry_interval=5.0,
    )


async def test_first_attempt_allowed(
    context,
    controller,
):

    assert controller.can_attempt(
        context.original.tunnel_id
    )


async def test_successful_attempt(
    context,
    controller,
):

    tunnel_id = context.original.tunnel_id

    result = await controller.attempt(tunnel_id)

    assert result is not None

    status = controller.get_status(tunnel_id)

    assert status.attempts == 1

    assert status.failures == 0

    assert not status.exhausted

    assert status.replacement_id == (
        result.new_tunnel_id
    )


async def test_success_prevents_duplicate_rebuild(
    context,
    controller,
):

    tunnel_id = context.original.tunnel_id

    await controller.attempt(tunnel_id)

    assert not controller.can_attempt(tunnel_id)

    assert await controller.attempt(tunnel_id) is None

    assert context.manager.build_tunnel.await_count == 1


async def test_failed_attempt_counted(
    context,
    controller,
    monkeypatch,
):

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        AsyncMock(
            side_effect=TunnelRecoveryError(
                "Test failure"
            )
        ),
    )

    tunnel_id = context.original.tunnel_id

    assert await controller.attempt(tunnel_id) is None

    status = controller.get_status(tunnel_id)

    assert status.attempts == 1

    assert status.failures == 1

    assert not status.exhausted


async def test_retry_delay(
    context,
    controller,
    monkeypatch,
):

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        AsyncMock(
            side_effect=TunnelRecoveryError(
                "Test failure"
            )
        ),
    )

    tunnel_id = context.original.tunnel_id

    await controller.attempt(tunnel_id)

    assert not controller.can_attempt(tunnel_id)

    assert await controller.attempt(tunnel_id) is None

    status = controller.get_status(tunnel_id)

    assert status.attempts == 1


async def test_retry_after_delay(
    context,
    controller,
    monkeypatch,
):

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        AsyncMock(
            side_effect=TunnelRecoveryError(
                "Test failure"
            )
        ),
    )

    tunnel_id = context.original.tunnel_id

    await controller.attempt(tunnel_id)

    status = controller.get_status(tunnel_id)

    # Имитируем завершение периода ожидания.
    status.next_attempt_at = 0

    assert controller.can_attempt(tunnel_id)

    await controller.attempt(tunnel_id)

    assert status.attempts == 2

    assert status.failures == 2


async def test_attempt_limit(
    context,
    controller,
    monkeypatch,
):

    recover = AsyncMock(
        side_effect=TunnelRecoveryError(
            "Test failure"
        )
    )

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        recover,
    )

    tunnel_id = context.original.tunnel_id

    for _ in range(3):

        await controller.attempt(tunnel_id)

        status = controller.get_status(tunnel_id)

        status.next_attempt_at = 0

    assert status.attempts == 3

    assert status.failures == 3

    assert status.exhausted

    assert not controller.can_attempt(tunnel_id)

    await controller.attempt(tunnel_id)

    assert recover.await_count == 3


async def test_success_after_failure(
    context,
    controller,
    monkeypatch,
):

    original_recover = context.recovery.recover_once

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        AsyncMock(
            side_effect=TunnelRecoveryError(
                "Temporary failure"
            )
        ),
    )

    tunnel_id = context.original.tunnel_id

    await controller.attempt(tunnel_id)

    status = controller.get_status(tunnel_id)

    status.next_attempt_at = 0

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        original_recover,
    )

    result = await controller.attempt(tunnel_id)

    assert result is not None

    assert status.attempts == 2

    assert status.failures == 1

    assert status.replacement_id == result.new_tunnel_id


async def test_parallel_attempt_blocked(
    context,
    controller,
    monkeypatch,
):

    started = asyncio.Event()

    release = asyncio.Event()

    original_recover = context.recovery.recover_once

    async def delayed_recover(tunnel_id):

        started.set()

        await release.wait()

        return await original_recover(tunnel_id)

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        delayed_recover,
    )

    tunnel_id = context.original.tunnel_id

    task = asyncio.create_task(
        controller.attempt(tunnel_id)
    )

    try:

        await started.wait()

        assert not controller.can_attempt(tunnel_id)

        assert await controller.attempt(tunnel_id) is None

    finally:

        release.set()

        await task


async def test_cancelled_attempt(
    context,
    controller,
    monkeypatch,
):

    started = asyncio.Event()

    async def delayed_recover(tunnel_id):

        started.set()

        await asyncio.sleep(10)

    monkeypatch.setattr(
        context.recovery,
        "recover_once",
        delayed_recover,
    )

    tunnel_id = context.original.tunnel_id

    task = asyncio.create_task(
        controller.attempt(tunnel_id)
    )

    await started.wait()

    task.cancel()

    with pytest.raises(asyncio.CancelledError):

        await task

    status = controller.get_status(tunnel_id)

    assert status.attempts == 0

    assert status.failures == 0

    assert controller.can_attempt(tunnel_id)


async def test_unknown_tunnel(controller):

    tunnel_id = b"\xff" * 16

    assert not controller.can_attempt(tunnel_id)

    assert await controller.attempt(tunnel_id) is None

    assert controller.get_status(tunnel_id) is None


async def test_closed_tunnel_not_recovered(
    context,
    controller,
):

    tunnel_id = context.original.tunnel_id

    context.original_entry.state_machine.begin_close()

    assert not controller.can_attempt(tunnel_id)

    assert await controller.attempt(tunnel_id) is None


async def test_cleanup_closed_tunnel(
    context,
    controller,
):

    tunnel_id = context.original.tunnel_id

    await controller.attempt(tunnel_id)

    assert controller.get_status(tunnel_id) is not None

    context.original_entry.state_machine.begin_close()

    assert controller.cleanup() == 1

    assert controller.get_status(tunnel_id) is None


async def test_cleanup_preserves_degraded_tunnel(
    context,
    controller,
):

    tunnel_id = context.original.tunnel_id

    await controller.attempt(tunnel_id)

    assert controller.cleanup() == 0

    assert controller.get_status(tunnel_id) is not None


@pytest.mark.parametrize(
    "max_attempts",
    [0, -1, True, 1.5],
)
async def test_invalid_attempt_limit(
    context,
    max_attempts,
):

    with pytest.raises(TunnelRecoveryError):

        TunnelRecoveryController(
            recovery=context.recovery,
            max_attempts=max_attempts,
        )


@pytest.mark.parametrize(
    "retry_interval",
    [0, -1, True, float("inf"), float("nan")],
    ids=["zero", "negative", "bool", "inf", "nan"],
)
async def test_invalid_retry_interval(
    context,
    retry_interval,
):

    with pytest.raises(TunnelRecoveryError):

        TunnelRecoveryController(
            recovery=context.recovery,
            retry_interval=retry_interval,
        )