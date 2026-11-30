import asyncio

import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.app_messages import (
    create_app_message,
    encode_app_message,
    decode_app_message,
)

from p2p.tunnel.app_manager import (
    ApplicationMessageManager,
    ApplicationAckTimeout,
)

from p2p.tunnel.app_storage import (
    ApplicationMessageStorage,
    AppMessageConflictError,
    MessageStatus,
    MessageDirection,
)

from test_app_manager import (
    context,
    make_tunnel,
    make_storage,
    SOURCE,
    DESTINATION,
)


pytestmark = pytest.mark.asyncio

MESSAGE_ID = b"\xaa" * 16


@pytest.fixture
def persistent_context(context, tmp_path):

    tunnel, source, destination, *_ = context

    source.message_storage = (
        ApplicationMessageStorage(
            tmp_path / "source.sqlite3",
            SOURCE,
        )
    )

    destination.message_storage = (
        ApplicationMessageStorage(
            tmp_path / "destination.sqlite3",
            DESTINATION,
        )
    )

    return context


async def test_outgoing_history(
    persistent_context,
):

    tunnel, source, destination, *_ = (
        persistent_context
    )

    await source.send_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=MESSAGE_ID,
    )

    records = source.history()

    assert len(records) == 1

    assert (
        records[0].status
        == MessageStatus.DELIVERED
    )

    assert records[0].content == b"hello"

    assert records[0].message_id == MESSAGE_ID

    await source.close()
    await destination.close()


async def test_incoming_history(
    persistent_context,
):

    tunnel, source, destination, *_ = (
        persistent_context
    )

    await source.send_message(
        tunnel.tunnel_id,
        b"hello",
    )

    records = destination.history()

    assert len(records) == 1

    assert (
        records[0].status
        == MessageStatus.RECEIVED
    )

    assert (
        records[0].direction
        == MessageDirection.INCOMING
    )

    assert records[0].content == b"hello"

    await source.close()
    await destination.close()


async def test_duplicate_message_delivered_once(
    persistent_context,
):

    tunnel, source, destination, _, _, _, deliver = (
        persistent_context
    )

    for _ in range(2):

        ack = await source.send_message(
            tunnel.tunnel_id,
            b"hello",
            message_id=MESSAGE_ID,
        )

        assert ack["message_id"] == MESSAGE_ID

    deliver.assert_awaited_once()

    assert len(source.history()) == 1

    assert len(destination.history()) == 1

    await source.close()
    await destination.close()


async def test_duplicate_receives_second_ack(
    persistent_context,
):

    tunnel, source, destination, *_ = (
        persistent_context
    )

    original_send = destination.send

    acknowledgements = []

    async def capture_ack(tunnel_id, data):

        message_type, payload = (
            decode_app_message(data)
        )

        assert message_type == MessageType.APP_ACK

        acknowledgements.append(payload)

        return await original_send(
            tunnel_id,
            data,
        )

    destination.send = capture_ack

    for _ in range(2):

        await source.send_message(
            tunnel.tunnel_id,
            b"hello",
            message_id=MESSAGE_ID,
        )

    assert len(acknowledgements) == 2

    assert all(
        ack["message_id"] == MESSAGE_ID
        for ack in acknowledgements
    )

    await source.close()
    await destination.close()


async def test_outgoing_conflict(
    persistent_context,
):

    tunnel, source, destination, *_ = (
        persistent_context
    )

    await source.send_message(
        tunnel.tunnel_id,
        b"original",
        message_id=MESSAGE_ID,
    )

    with pytest.raises(AppMessageConflictError):

        await source.send_message(
            tunnel.tunnel_id,
            b"modified",
            message_id=MESSAGE_ID,
        )

    assert source.history()[0].content == b"original"

    await source.close()
    await destination.close()


@pytest.mark.parametrize(
    "field,value",
    [
        ("content", b"modified"),
        ("timestamp_ms", 999999),
    ],
)
async def test_incoming_conflict(
    persistent_context,
    field,
    value,
):

    tunnel, source, destination, _, entry, _, deliver = (
        persistent_context
    )

    await source.send_message(
        tunnel.tunnel_id,
        b"original",
        message_id=MESSAGE_ID,
    )

    message = destination.history()[0].to_payload()

    message[field] = value

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    assert not await destination.handle_data(
        entry,
        encoded,
    )

    deliver.assert_awaited_once()

    assert len(destination.history()) == 1

    await source.close()
    await destination.close()


async def test_retry_preserves_timestamp(
    persistent_context,
):

    tunnel, source, destination, *_ = (
        persistent_context
    )

    original_send = source.send

    timestamps = []

    async def capture_send(tunnel_id, data):

        _, payload = decode_app_message(data)

        timestamps.append(
            payload["timestamp_ms"]
        )

        return await original_send(
            tunnel_id,
            data,
        )

    source.send = capture_send

    for _ in range(2):

        await source.send_message(
            tunnel.tunnel_id,
            b"hello",
            message_id=MESSAGE_ID,
        )

        await asyncio.sleep(0.01)

    assert len(timestamps) == 2

    assert timestamps[0] == timestamps[1]

    await source.close()
    await destination.close()


async def test_lost_ack_status(
    persistent_context,
):

    tunnel, source, destination, *_ = (
        persistent_context
    )

    async def drop_ack(tunnel_id, data):

        return b"\x00" * 16

    destination.send = drop_ack

    source.ack_timeout = 0.05

    with pytest.raises(ApplicationAckTimeout):

        await source.send_message(
            tunnel.tunnel_id,
            b"hello",
            message_id=MESSAGE_ID,
        )

    assert (
        source.history()[0].status
        == MessageStatus.UNCONFIRMED
    )

    assert (
        destination.history()[0].status
        == MessageStatus.RECEIVED
    )

    await source.close()
    await destination.close()


async def test_retry_after_lost_ack(
    persistent_context,
):

    tunnel, source, destination, _, _, _, deliver = (
        persistent_context
    )

    original_send = destination.send

    async def drop_ack(tunnel_id, data):

        return b"\x00" * 16

    destination.send = drop_ack

    source.ack_timeout = 0.05

    with pytest.raises(ApplicationAckTimeout):

        await source.send_message(
            tunnel.tunnel_id,
            b"hello",
            message_id=MESSAGE_ID,
        )

    destination.send = original_send

    source.ack_timeout = 0.5

    ack = await source.send_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=MESSAGE_ID,
    )

    assert ack["message_id"] == MESSAGE_ID

    assert (
        source.history()[0].status
        == MessageStatus.DELIVERED
    )

    deliver.assert_awaited_once()

    await source.close()
    await destination.close()


async def test_rejected_message_not_saved(
    persistent_context,
):

    tunnel, source, destination, _, _, _, deliver = (
        persistent_context
    )

    deliver.return_value = False

    from p2p.tunnel.app_manager import (
        ApplicationMessageError,
    )

    with pytest.raises(ApplicationMessageError):

        await source.send_message(
            tunnel.tunnel_id,
            b"rejected",
            message_id=MESSAGE_ID,
        )

    assert destination.history() == ()

    assert (
        source.history()[0].status
        == MessageStatus.UNCONFIRMED
    )

    await source.close()
    await destination.close()


async def test_concurrent_duplicate_messages(
    persistent_context,
):

    _, source, destination, _, entry, _, deliver = (
        persistent_context
    )

    async def slow_delivery(entry, message):

        await asyncio.sleep(0.01)

        return True

    deliver.side_effect = slow_delivery

    message = create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content=b"hello",
        message_id=MESSAGE_ID,
        timestamp_ms=1000,
    )

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    results = await asyncio.gather(
        *(
            destination.handle_data(
                entry,
                encoded,
            )
            for _ in range(5)
        )
    )

    assert all(results)

    deliver.assert_awaited_once()

    assert len(destination.history()) == 1

    await source.close()
    await destination.close()


async def test_deduplication_after_manager_restart(
    persistent_context,
):

    tunnel, source, destination, _, entry, _, deliver = (
        persistent_context
    )

    await source.send_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=MESSAGE_ID,
    )

    message = destination.history()[0].to_payload()

    await destination.close()

    reopened = ApplicationMessageStorage(
        destination.message_storage.path,
        DESTINATION,
    )

    restarted = ApplicationMessageManager(
        storage=destination.storage,
        send=destination.send,
        deliver=deliver,
        message_storage=reopened,
    )

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    assert await restarted.handle_data(
        entry,
        encoded,
    )

    deliver.assert_awaited_once()

    assert len(restarted.history()) == 1

    await restarted.close()
    await source.close()


async def test_duplicate_across_tunnels(
    persistent_context,
):

    tunnel, source, destination, _, _, _, deliver = (
        persistent_context
    )

    await source.send_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=MESSAGE_ID,
    )

    second_tunnel = make_tunnel()

    second_entry = destination.storage.add(
        second_tunnel
    )

    for node_id in second_tunnel.route.nodes[1:]:

        second_entry.state_machine.confirm_node(
            node_id
        )

    second_entry.state_machine.activate()

    message = destination.history()[0].to_payload()

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    assert await destination.handle_data(
        second_entry,
        encoded,
    )

    deliver.assert_awaited_once()

    assert len(destination.history()) == 1

    await source.close()
    await destination.close()