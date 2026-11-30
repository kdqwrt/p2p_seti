import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from p2p.tunnel.models import Tunnel, TunnelRoute
from p2p.tunnel.manager import TunnelBuildError
from p2p.tunnel.pool import TunnelPool, TunnelPoolError
from p2p.tunnel.pool_controller import TunnelPoolController
from p2p.tunnel.storage import TunnelStorage


SOURCE = b"\x01" * 32
DESTINATION = b"\x02" * 32
OTHER_DESTINATION = b"\x03" * 32

RELAYS = (
    b"\x04" * 32,
    b"\x05" * 32,
    b"\x06" * 32,
)


class PoolTestEnvironment:

    def __init__(self):
        self.storage = TunnelStorage(
            local_node_id=SOURCE
        )

        self.established = set()

        self.check_e2e = Mock(
            side_effect=lambda tunnel_id: (
                tunnel_id in self.established
            )
        )

        self.pool = TunnelPool(
            storage=self.storage,
            check_e2e=self.check_e2e,
            target_size=3,
        )

        self.manager = Mock()
        self.manager.storage = self.storage

        self.manager.build_tunnel = AsyncMock(
            side_effect=self.build_tunnel
        )

        self.establish_e2e = AsyncMock(
            side_effect=self.establish
        )

        self.close_tunnel = AsyncMock(
            side_effect=self.close
        )

        self.controller = TunnelPoolController(
            pool=self.pool,
            manager=self.manager,
            establish_e2e=self.establish_e2e,
            close_tunnel=self.close_tunnel,
            retry_interval=5.0,
            max_retry_interval=60.0,
        )

        self.pool.register(DESTINATION)

    async def build_tunnel(
        self,
        destination_node_id,
        *,
        excluded_node_ids=None,
    ):
        route = TunnelRoute(
            source_node_id=SOURCE,
            relay_node_ids=RELAYS,
            destination_node_id=destination_node_id,
        )

        tunnel = Tunnel(route=route)

        entry = self.storage.add(tunnel)

        for node_id in route.nodes[1:]:
            entry.state_machine.confirm_node(node_id)

        entry.state_machine.activate()

        return entry.tunnel

    async def establish(self, tunnel_id):
        self.established.add(tunnel_id)

    async def close(self, tunnel_id, *, reason):
        self.established.discard(tunnel_id)

        entry = self.storage.get(tunnel_id)

        if entry is None:
            return False

        entry.state_machine.begin_close(reason)
        entry.state_machine.finish_close()

        self.storage.remove(tunnel_id)

        return True

    async def add_secure_tunnel(
        self,
        destination=DESTINATION,
    ):
        tunnel = await self.build_tunnel(destination)

        await self.establish(tunnel.tunnel_id)

        return tunnel


@pytest.fixture
def env():
    return PoolTestEnvironment()


def test_initial_refill_available(env):
    assert env.controller.can_refill(DESTINATION)
    assert not env.controller.is_refilling(DESTINATION)


def test_unregistered_destination(env):
    assert not env.controller.can_refill(
        OTHER_DESTINATION
    )


@pytest.mark.asyncio
async def test_refill_unregistered_destination(env):
    with pytest.raises(TunnelPoolError):
        await env.controller.refill(
            OTHER_DESTINATION
        )


@pytest.mark.asyncio
async def test_build_three_tunnels(env):
    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 3
    assert result.active_count == 3
    assert result.is_ready
    assert result.error is None

    assert len(set(result.created_tunnel_ids)) == 3

    assert env.manager.build_tunnel.await_count == 3
    assert env.establish_e2e.await_count == 3

    assert env.pool.get_status(
        DESTINATION
    ).is_ready


@pytest.mark.asyncio
async def test_all_tunnels_have_e2e(env):
    result = await env.controller.refill(
        DESTINATION
    )

    for tunnel_id in result.created_tunnel_ids:
        assert tunnel_id in env.established

        entry = env.storage.require(tunnel_id)

        assert entry.is_active


@pytest.mark.asyncio
async def test_no_extra_tunnels(env):
    await env.controller.refill(DESTINATION)

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 0
    assert result.active_count == 3
    assert result.is_ready

    assert env.manager.build_tunnel.await_count == 3


@pytest.mark.asyncio
async def test_refill_partial_pool(env):
    await env.add_secure_tunnel()
    await env.add_secure_tunnel()

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 1
    assert result.active_count == 3
    assert result.is_ready


@pytest.mark.asyncio
async def test_refill_after_degradation(env):
    await env.controller.refill(DESTINATION)

    primary = env.pool.select_tunnel(
        DESTINATION
    )

    entry = env.storage.require(primary)

    entry.state_machine.mark_degraded()

    assert env.controller.can_refill(
        DESTINATION
    )

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 1
    assert result.active_count == 3
    assert result.is_ready

    assert primary not in (
        env.pool.get_active_tunnel_ids(
            DESTINATION
        )
    )


@pytest.mark.asyncio
async def test_refill_after_e2e_failure(env):
    await env.controller.refill(DESTINATION)

    primary = env.pool.select_tunnel(
        DESTINATION
    )

    env.established.remove(primary)

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 1
    assert result.active_count == 3
    assert result.is_ready


@pytest.mark.asyncio
async def test_existing_relays_excluded(env):
    await env.add_secure_tunnel()

    await env.controller.refill(DESTINATION)

    first_call = (
        env.manager.build_tunnel.await_args_list[0]
    )

    assert first_call.kwargs[
        "excluded_node_ids"
    ] == set(RELAYS)


@pytest.mark.asyncio
async def test_shared_relays_fallback(env):
    await env.add_secure_tunnel()

    async def build(
        destination_node_id,
        *,
        excluded_node_ids=None,
    ):
        if excluded_node_ids:
            raise TunnelBuildError(
                "ROUTE_SELECTION_FAILED",
                "Not enough independent relays",
            )

        return await env.build_tunnel(
            destination_node_id
        )

    env.manager.build_tunnel.side_effect = build

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.is_ready
    assert result.created_count == 2

    # Для каждого нового туннеля сначала
    # пробуем независимый маршрут.
    assert env.manager.build_tunnel.await_count == 4


@pytest.mark.asyncio
async def test_build_failure(env):
    env.manager.build_tunnel.side_effect = (
        RuntimeError("Build failed")
    )

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 0
    assert result.active_count == 0
    assert not result.is_ready
    assert result.error is not None

    status = env.controller.get_refill_status(
        DESTINATION
    )

    assert status.attempts == 1
    assert status.consecutive_failures == 1


@pytest.mark.asyncio
async def test_e2e_failure_closes_tunnel(env):
    env.establish_e2e.side_effect = (
        RuntimeError("E2E failed")
    )

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 0
    assert result.active_count == 0
    assert result.error is not None

    assert env.close_tunnel.await_count == 1
    assert len(env.storage) == 0


@pytest.mark.asyncio
async def test_missing_e2e_session(env):
    env.establish_e2e.side_effect = None
    env.establish_e2e.return_value = None

    result = await env.controller.refill(
        DESTINATION
    )

    assert not result.is_ready
    assert result.created_count == 0
    assert result.error is not None

    assert env.close_tunnel.await_count == 1
    assert len(env.storage) == 0


@pytest.mark.asyncio
async def test_partial_success_preserved(env):
    counter = 0

    async def establish(tunnel_id):
        nonlocal counter

        counter += 1

        if counter == 2:
            raise RuntimeError("E2E failed")

        await env.establish(tunnel_id)

    env.establish_e2e.side_effect = establish

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.created_count == 1
    assert result.active_count == 1
    assert not result.is_ready
    assert result.error is not None

    assert len(env.storage) == 1


@pytest.mark.asyncio
async def test_retry_delay(env):
    env.manager.build_tunnel.side_effect = (
        RuntimeError("Unavailable")
    )

    await env.controller.refill(DESTINATION)

    assert not env.controller.can_refill(
        DESTINATION
    )

    with pytest.raises(TunnelPoolError):
        await env.controller.refill(
            DESTINATION
        )


@pytest.mark.asyncio
async def test_retry_after_delay(env):
    env.manager.build_tunnel.side_effect = (
        RuntimeError("Unavailable")
    )

    await env.controller.refill(DESTINATION)

    status = env.controller.get_refill_status(
        DESTINATION
    )

    status.next_attempt_at = 0

    env.manager.build_tunnel.side_effect = (
        env.build_tunnel
    )

    assert env.controller.can_refill(
        DESTINATION
    )

    result = await env.controller.refill(
        DESTINATION
    )

    assert result.is_ready
    assert status.attempts == 2
    assert status.consecutive_failures == 0
    assert status.next_attempt_at == 0


@pytest.mark.asyncio
async def test_exponential_backoff(
    env, monkeypatch
):
    monkeypatch.setattr(
        "p2p.tunnel.pool_controller.time.monotonic",
        lambda: 100.0,
    )

    expected_delays = [5, 10, 20, 40, 60, 60]

    for delay in expected_delays:
        env.controller._record_failure(
            DESTINATION
        )

        status = env.controller.get_refill_status(
            DESTINATION
        )

        assert status.next_attempt_at == (
            100.0 + delay
        )


@pytest.mark.asyncio
async def test_concurrent_refill_rejected(env):
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_build(
        destination_node_id,
        *,
        excluded_node_ids=None,
    ):
        started.set()

        await release.wait()

        return await env.build_tunnel(
            destination_node_id
        )

    env.manager.build_tunnel.side_effect = slow_build

    task = asyncio.create_task(
        env.controller.refill(DESTINATION)
    )

    try:
        await asyncio.wait_for(
            started.wait(),
            timeout=2,
        )

        assert env.controller.is_refilling(
            DESTINATION
        )

        assert not env.controller.can_refill(
            DESTINATION
        )

        with pytest.raises(TunnelPoolError):
            await env.controller.refill(
                DESTINATION
            )

    finally:
        release.set()

        result = await task

    assert result.is_ready

    assert not env.controller.is_refilling(
        DESTINATION
    )


@pytest.mark.asyncio
async def test_cancel_during_e2e(env):
    started = asyncio.Event()

    async def slow_establish(tunnel_id):
        started.set()

        await asyncio.Event().wait()

    env.establish_e2e.side_effect = slow_establish

    task = asyncio.create_task(
        env.controller.refill(DESTINATION)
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

    assert len(env.storage) == 0
    assert env.close_tunnel.await_count == 1

    assert not env.controller.is_refilling(
        DESTINATION
    )


@pytest.mark.asyncio
async def test_unregister_during_build(env):
    async def build(
        destination_node_id,
        *,
        excluded_node_ids=None,
    ):
        tunnel = await env.build_tunnel(
            destination_node_id
        )

        env.pool.unregister(destination_node_id)

        return tunnel

    env.manager.build_tunnel.side_effect = build

    result = await env.controller.refill(
        DESTINATION
    )

    assert not result.is_ready
    assert result.created_count == 0
    assert len(env.storage) == 0

    assert env.close_tunnel.await_count == 1


@pytest.mark.asyncio
async def test_independent_pools(env):
    env.pool.register(OTHER_DESTINATION)

    first, second = await asyncio.gather(
        env.controller.refill(DESTINATION),
        env.controller.refill(OTHER_DESTINATION),
    )

    assert first.is_ready
    assert second.is_ready

    assert first.created_count == 3
    assert second.created_count == 3

    assert set(first.created_tunnel_ids).isdisjoint(
        second.created_tunnel_ids
    )


@pytest.mark.asyncio
async def test_cleanup_unregistered_status(env):
    await env.controller.refill(DESTINATION)

    assert env.controller.get_refill_status(
        DESTINATION
    ) is not None

    env.pool.unregister(DESTINATION)

    env.controller.cleanup()

    assert env.controller.get_refill_status(
        DESTINATION
    ) is None


@pytest.mark.asyncio
async def test_ready_pool_does_not_need_refill(env):
    await env.controller.refill(DESTINATION)

    assert not env.controller.can_refill(
        DESTINATION
    )
