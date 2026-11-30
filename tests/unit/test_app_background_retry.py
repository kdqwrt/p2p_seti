from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import asyncio
import time

import pytest

from p2p.node.node import Node
from p2p.tunnel.storage import TunnelRole
from p2p.tunnel.app_manager import MessageRetryResult


SOURCE = bytes([1]) * 32
DESTINATION = bytes([2]) * 32

TUNNEL_ID = bytes([3]) * 16
SECOND_TUNNEL_ID = bytes([4]) * 16

MESSAGE_ID = bytes([5]) * 16


def make_entry(
    tunnel_id=TUNNEL_ID,
    role=TunnelRole.SOURCE,
):
    return SimpleNamespace(
        tunnel_id=tunnel_id,
        role=role,
        is_active=True,
        tunnel=SimpleNamespace(
            route=SimpleNamespace(
                source_node_id=SOURCE,
                destination_node_id=DESTINATION,
            )
        ),
    )


@pytest.fixture
def context():

    node = Node.__new__(Node)

    entry = make_entry()

    node.ake_enabled = True

    node.config = SimpleNamespace(
        alpha=3,
        tunnel_health_check_interval=5.0,
    )

    node.tunnel_storage = SimpleNamespace(
        get=Mock(return_value=entry),
        active_entries=Mock(
            return_value=(entry,)
        ),
    )

    node.app_manager = SimpleNamespace(
        is_retrying=Mock(return_value=False),
        has_pending_for_peer=Mock(
            return_value=False
        ),
        has_unconfirmed_messages=Mock(
            return_value=True
        ),
        retry_unconfirmed=AsyncMock(
            return_value=MessageRetryResult(
                tunnel_id=TUNNEL_ID,
                delivered_ids=(MESSAGE_ID,),
                failed_ids=(),
                skipped_ids=(),
            )
        ),
    )

    node.tunnel_switcher = SimpleNamespace(
        is_switching_peer=Mock(
            return_value=False
        ),
    )

    node.is_tunnel_e2e_established = Mock(
        return_value=True
    )

    node._tunnel_recovery_peers = {}

    node._app_retry_tasks = {}
    node._app_retry_failures = {}
    node._app_retry_next_at = {}

    node._tunnel_pool_tasks = {}
    node.tunnel_pool = None
    node.tunnel_pool_controller = None

    node._app_retry_batch_size = 100
    node._app_retry_max_failures = 3

    return node, entry


def test_source_peer(context):

    node, entry = context

    assert node._get_app_retry_peer(
        entry
    ) == DESTINATION


def test_destination_peer(context):

    node, entry = context

    entry.role = TunnelRole.DESTINATION

    assert node._get_app_retry_peer(
        entry
    ) == SOURCE


def test_relay_has_no_application_peer(context):

    node, entry = context

    entry.role = TunnelRole.RELAY

    assert node._get_app_retry_peer(
        entry
    ) is None


def test_ready_tunnel_can_retry(context):

    node, entry = context

    assert node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_inactive_tunnel_cannot_retry(context):

    node, entry = context

    entry.is_active = False

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_e2e_required(context):

    node, entry = context

    node.is_tunnel_e2e_established.return_value = False

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_empty_queue_is_skipped(context):

    node, entry = context

    node.app_manager.has_unconfirmed_messages.return_value = False

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_pending_messages_prevent_retry(context):

    node, entry = context

    node.app_manager.has_pending_for_peer.return_value = True

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_recovery_prevents_retry(context):

    node, entry = context

    node._tunnel_recovery_peers[
        TUNNEL_ID
    ] = DESTINATION

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_switch_prevents_retry(context):

    node, entry = context

    node.tunnel_switcher.is_switching_peer.return_value = True

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_existing_retry_prevents_duplicate(context):

    node, entry = context

    node.app_manager.is_retrying.return_value = True

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_background_task_prevents_duplicate(context):

    node, entry = context

    node._app_retry_tasks[
        DESTINATION
    ] = Mock()

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_retry_limit(context):

    node, entry = context

    node._app_retry_failures[
        TUNNEL_ID
    ] = 3

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_retry_cooldown(context):

    node, entry = context

    node._app_retry_next_at[
        TUNNEL_ID
    ] = time.monotonic() + 60

    assert not node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_retry_after_cooldown(context):

    node, entry = context

    node._app_retry_next_at[
        TUNNEL_ID
    ] = time.monotonic() - 1

    assert node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )


def test_failure_counter_increases(context):

    node, _ = context

    node._record_app_retry_result(
        TUNNEL_ID,
        successful=False,
    )

    assert node._app_retry_failures[
        TUNNEL_ID
    ] == 1

    assert node._app_retry_next_at[
        TUNNEL_ID
    ] > time.monotonic()


def test_success_resets_failure_counter(context):

    node, _ = context

    node._app_retry_failures[
        TUNNEL_ID
    ] = 2

    node._record_app_retry_result(
        TUNNEL_ID,
        successful=True,
    )

    assert TUNNEL_ID not in (
        node._app_retry_failures
    )


@pytest.mark.asyncio
async def test_successful_background_retry(context):

    node, _ = context

    await node._run_app_retry(
        TUNNEL_ID,
        DESTINATION,
    )

    node.app_manager.retry_unconfirmed.assert_awaited_once_with(
        TUNNEL_ID,
        limit=100,
    )

    assert TUNNEL_ID not in (
        node._app_retry_failures
    )


@pytest.mark.asyncio
async def test_failed_background_retry(context):

    node, _ = context

    node.app_manager.retry_unconfirmed.return_value = (
        MessageRetryResult(
            tunnel_id=TUNNEL_ID,
            delivered_ids=(),
            failed_ids=(MESSAGE_ID,),
            skipped_ids=(),
        )
    )

    await node._run_app_retry(
        TUNNEL_ID,
        DESTINATION,
    )

    assert node._app_retry_failures[
        TUNNEL_ID
    ] == 1


@pytest.mark.asyncio
async def test_retry_exception_is_handled(context):

    node, _ = context

    node.app_manager.retry_unconfirmed.side_effect = (
        RuntimeError("Temporary failure")
    )

    await node._run_app_retry(
        TUNNEL_ID,
        DESTINATION,
    )

    assert node._app_retry_failures[
        TUNNEL_ID
    ] == 1


@pytest.mark.asyncio
async def test_retry_cancellation(context):

    node, _ = context

    node.app_manager.retry_unconfirmed.side_effect = (
        asyncio.CancelledError()
    )

    with pytest.raises(asyncio.CancelledError):

        await node._run_app_retry(
            TUNNEL_ID,
            DESTINATION,
        )

    assert TUNNEL_ID not in (
        node._app_retry_failures
    )


@pytest.mark.asyncio
async def test_scheduler_starts_retry(context):

    node, _ = context

    node._schedule_app_retries()

    assert DESTINATION in (
        node._app_retry_tasks
    )

    task = node._app_retry_tasks[
        DESTINATION
    ]

    await task
    await asyncio.sleep(0)

    assert not node._app_retry_tasks

    node.app_manager.retry_unconfirmed.assert_awaited_once()


@pytest.mark.asyncio
async def test_scheduler_does_not_duplicate_peer(context):

    node, entry = context

    second_entry = make_entry(
        SECOND_TUNNEL_ID
    )

    node.tunnel_storage.active_entries.return_value = (
        entry,
        second_entry,
    )

    node._schedule_app_retries()

    assert len(node._app_retry_tasks) == 1

    await asyncio.gather(
        *tuple(node._app_retry_tasks.values())
    )

    await asyncio.sleep(0)

    node.app_manager.retry_unconfirmed.assert_awaited_once()


@pytest.mark.asyncio
async def test_scheduler_respects_alpha(context):

    node, entry = context

    node.config.alpha = 1

    second_entry = make_entry(
        SECOND_TUNNEL_ID
    )

    second_entry.tunnel.route.destination_node_id = (
        bytes([9]) * 32
    )

    node.tunnel_storage.active_entries.return_value = (
        entry,
        second_entry,
    )

    node._schedule_app_retries()

    assert len(node._app_retry_tasks) == 1

    await asyncio.gather(
        *tuple(node._app_retry_tasks.values())
    )

    await asyncio.sleep(0)


def test_scheduler_skips_relay(context):

    node, entry = context

    entry.role = TunnelRole.RELAY

    node._schedule_app_retries()

    assert not node._app_retry_tasks


def test_scheduler_disabled_without_ake(context):

    node, _ = context

    node.ake_enabled = False

    node._schedule_app_retries()

    assert not node._app_retry_tasks


def test_cleanup_removed_tunnel(context):

    node, _ = context

    node._app_retry_failures[
        TUNNEL_ID
    ] = 3

    node._app_retry_next_at[
        TUNNEL_ID
    ] = time.monotonic()

    node.tunnel_storage.get.return_value = None

    node._cleanup_app_retry_statuses()

    assert not node._app_retry_failures
    assert not node._app_retry_next_at


def test_cleanup_preserves_active_tunnel(context):

    node, _ = context

    node._app_retry_failures[
        TUNNEL_ID
    ] = 2

    node._cleanup_app_retry_statuses()

    assert node._app_retry_failures[
        TUNNEL_ID
    ] == 2


def test_new_tunnel_has_new_retry_budget(context):

    node, entry = context

    node._app_retry_failures[
        TUNNEL_ID
    ] = 3

    entry.tunnel_id = SECOND_TUNNEL_ID

    assert node._can_schedule_app_retry(
        entry,
        DESTINATION,
    )