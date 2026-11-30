import asyncio

import pytest
import pytest_asyncio
from p2p.protocol.constants import MessageType

from p2p.tunnel.app_messages import (
    create_app_message,
    decode_app_message,
)

from p2p.tunnel.app_manager import (
    ApplicationAckTimeout,
    ApplicationMessageError,
)

from p2p.tunnel.app_storage import MessageStatus

from test_app_manager import (
    context,
    make_tunnel,
    SOURCE,
    DESTINATION,
)

from test_app_deduplication import persistent_context


pytestmark = pytest.mark.asyncio

MESSAGE_ID = b"\xaa" * 16


def activate(entry):

    for node_id in (
        entry.state_machine.required_confirmations
    ):

        entry.state_machine.confirm_node(node_id)

    entry.state_machine.activate()


@pytest_asyncio.fixture
async def retry_context(persistent_context):

    old_tunnel, source, destination, _, _, _, deliver = (
        persistent_context
    )

    new_tunnel = make_tunnel()

    source_entry = source.storage.add(new_tunnel)

    destination_entry = destination.storage.add(
        new_tunnel
    )

    activate(source_entry)

    activate(destination_entry)

    transmissions = []

    async def send_from_source(tunnel_id, data):

        message_type, payload = decode_app_message(data)

        transmissions.append(
            (tunnel_id, message_type, payload)
        )

        accepted = await destination.handle_data(
            destination.storage.require(tunnel_id),
            data,
        )

        if not accepted:
            raise ApplicationMessageError(
                "Message rejected"
            )

        return b"\x01" * 16

    async def send_from_destination(tunnel_id, data):

        accepted = await source.handle_data(
            source.storage.require(tunnel_id),
            data,
        )

        if not accepted:
            raise ApplicationMessageError(
                "ACK rejected"
            )

        return b"\x02" * 16

    source.send = send_from_source

    destination.send = send_from_destination

    source.ack_timeout = 0.5

    try:

        yield (
            old_tunnel,
            new_tunnel,
            source,
            destination,
            deliver,
            transmissions,
        )

    finally:

        await source.close()

        await destination.close()


def save_unconfirmed(
    source,
    *,
    number=1,
    content=b"Test message",
    timestamp=1000,
):

    message = create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content=content,
        message_id=number.to_bytes(16, "big"),
        timestamp_ms=timestamp,
    )

    source.message_storage.save_outgoing(
        message
    )

    source.message_storage.set_outgoing_status(
        message["message_id"],
        MessageStatus.UNCONFIRMED,
    )

    return message


async def test_empty_retry_queue(retry_context):

    _, new, source, _, deliver, _ = retry_context

    result = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert result.all_delivered

    assert result.delivered_count == 0

    deliver.assert_not_awaited()


async def test_retry_through_new_tunnel(retry_context):

    _, new, source, _, deliver, transmissions = (
        retry_context
    )

    message = save_unconfirmed(source)

    result = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert result.delivered_ids == (
        message["message_id"],
    )

    assert result.all_delivered

    assert transmissions == [
        (
            new.tunnel_id,
            MessageType.APP_MESSAGE,
            message,
        )
    ]

    deliver.assert_awaited_once()


async def test_retry_preserves_original_payload(
    retry_context,
):

    _, new, source, _, _, transmissions = (
        retry_context
    )

    message = save_unconfirmed(
        source,
        content=b"Original content",
        timestamp=123456,
    )

    await source.retry_unconfirmed(new.tunnel_id)

    assert transmissions[0][2] == message


async def test_retry_updates_delivery_status(
    retry_context,
):

    _, new, source, destination, _, _ = (
        retry_context
    )

    save_unconfirmed(source)

    await source.retry_unconfirmed(new.tunnel_id)

    assert source.history()[0].status == (
        MessageStatus.DELIVERED
    )

    assert destination.history()[0].status == (
        MessageStatus.RECEIVED
    )


async def test_retry_after_lost_ack_on_old_tunnel(
    retry_context,
):

    old, new, source, destination, deliver, transmissions = (
        retry_context
    )

    original_send = destination.send

    async def drop_ack(tunnel_id, data):

        return b"\x00" * 16

    destination.send = drop_ack

    source.ack_timeout = 0.05

    with pytest.raises(ApplicationAckTimeout):

        await source.send_message(
            old.tunnel_id,
            b"Original message",
            message_id=MESSAGE_ID,
        )

    original = source.history()[0].to_payload()

    assert source.history()[0].status == (
        MessageStatus.UNCONFIRMED
    )

    destination.send = original_send

    source.ack_timeout = 0.5

    source.storage.require(
        old.tunnel_id
    ).state_machine.mark_degraded()

    result = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert result.delivered_ids == (MESSAGE_ID,)

    assert transmissions[0][0] == old.tunnel_id

    assert transmissions[1][0] == new.tunnel_id

    assert transmissions[0][2] == original

    assert transmissions[1][2] == original

    deliver.assert_awaited_once()

    assert len(source.history()) == 1

    assert len(destination.history()) == 1

    assert source.history()[0].status == (
        MessageStatus.DELIVERED
    )


async def test_delivered_messages_not_retried(
    retry_context,
):

    old, new, source, _, deliver, transmissions = (
        retry_context
    )

    await source.send_message(
        old.tunnel_id,
        b"Already delivered",
        message_id=MESSAGE_ID,
    )

    transmissions.clear()

    result = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert result.delivered_count == 0

    assert transmissions == []

    deliver.assert_awaited_once()


async def test_multiple_unconfirmed_messages(
    retry_context,
):

    _, new, source, _, deliver, _ = retry_context

    messages = [
        save_unconfirmed(
            source,
            number=number,
            timestamp=number * 1000,
        )
        for number in range(1, 4)
    ]

    result = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert result.delivered_ids == tuple(
        message["message_id"]
        for message in messages
    )

    assert result.delivered_count == 3

    assert result.all_delivered

    assert deliver.await_count == 3


async def test_retry_batch_limit(retry_context):

    _, new, source, _, _, _ = retry_context

    first = save_unconfirmed(
        source,
        number=1,
        timestamp=1000,
    )

    second = save_unconfirmed(
        source,
        number=2,
        timestamp=2000,
    )

    result = await source.retry_unconfirmed(
        new.tunnel_id,
        limit=1,
    )

    assert result.delivered_ids == (
        first["message_id"],
    )

    remaining = source.message_storage.get_unconfirmed(
        DESTINATION
    )

    assert len(remaining) == 1

    assert remaining[0].message_id == (
        second["message_id"]
    )


async def test_retry_failure_preserves_message(
    retry_context,
):

    _, new, source, _, _, _ = retry_context

    message = save_unconfirmed(source)

    async def fail(tunnel_id, data):

        raise OSError("Tunnel unavailable")

    source.send = fail

    result = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert result.failed_ids == (
        message["message_id"],
    )

    assert not result.all_delivered

    assert source.history()[0].status == (
        MessageStatus.UNCONFIRMED
    )


async def test_retry_stops_after_first_failure(
    retry_context,
):

    _, new, source, _, _, _ = retry_context

    first = save_unconfirmed(
        source,
        number=1,
        timestamp=1000,
    )

    second = save_unconfirmed(
        source,
        number=2,
        timestamp=2000,
    )

    calls = []

    async def fail(tunnel_id, data):

        calls.append(tunnel_id)

        raise OSError("Tunnel unavailable")

    source.send = fail

    result = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert result.failed_ids == (
        first["message_id"],
    )

    assert result.skipped_ids == (
        second["message_id"],
    )

    assert len(calls) == 1

    assert all(
        record.status == MessageStatus.UNCONFIRMED
        for record in source.history()
    )


async def test_retry_after_temporary_failure(
    retry_context,
):

    _, new, source, _, deliver, _ = retry_context

    message = save_unconfirmed(source)

    original_send = source.send

    async def fail(tunnel_id, data):

        raise OSError("Temporary failure")

    source.send = fail

    first = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert first.failed_count == 1

    source.send = original_send

    second = await source.retry_unconfirmed(
        new.tunnel_id
    )

    assert second.delivered_ids == (
        message["message_id"],
    )

    deliver.assert_awaited_once()


async def test_inactive_tunnel_rejected(retry_context):

    _, new, source, _, _, _ = retry_context

    save_unconfirmed(source)

    source.storage.require(
        new.tunnel_id
    ).state_machine.mark_degraded()

    with pytest.raises(ApplicationMessageError):

        await source.retry_unconfirmed(
            new.tunnel_id
        )


async def test_parallel_retry_rejected(retry_context):

    _, new, source, _, _, _ = retry_context

    save_unconfirmed(source)

    started = asyncio.Event()

    release = asyncio.Event()

    original_send = source.send

    async def slow_send(tunnel_id, data):

        started.set()

        await release.wait()

        return await original_send(
            tunnel_id,
            data,
        )

    source.send = slow_send

    source.ack_timeout = 5.0

    task = asyncio.create_task(
        source.retry_unconfirmed(new.tunnel_id)
    )

    try:

        await asyncio.wait_for(
            started.wait(),
            timeout=2,
        )

        assert source.is_retrying(DESTINATION)

        with pytest.raises(
            ApplicationMessageError,
            match="Message retry is already in progress",
        ):

            await source.retry_unconfirmed(
                new.tunnel_id
            )

    finally:

        release.set()

        await task

    assert not source.is_retrying(DESTINATION)


async def test_retry_cancellation(retry_context):

    _, new, source, _, _, _ = retry_context

    save_unconfirmed(source)

    started = asyncio.Event()

    async def slow_send(tunnel_id, data):

        started.set()

        await asyncio.sleep(10)

    source.send = slow_send

    source.ack_timeout = 5.0

    task = asyncio.create_task(
        source.retry_unconfirmed(new.tunnel_id)
    )

    await asyncio.wait_for(
        started.wait(),
        timeout=2,
    )

    task.cancel()

    with pytest.raises(asyncio.CancelledError):

        await task

    assert not source.is_retrying(DESTINATION)

    assert source.pending_count == 0

    assert source.history()[0].status == (
        MessageStatus.UNCONFIRMED
    )
