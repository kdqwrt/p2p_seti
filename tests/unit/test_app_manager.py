import asyncio
from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
)

from p2p.tunnel.storage import TunnelStorage

from p2p.tunnel.app_messages import (
    create_app_message,
    create_app_ack,
    encode_app_message,
    decode_app_message,
)

from p2p.tunnel.app_manager import (
    ApplicationMessageManager,
    ApplicationMessageError,
    ApplicationAckTimeout,
)


pytestmark = pytest.mark.asyncio


SOURCE = b"\x01" * 32

RELAYS = (
    b"\x02" * 32,
    b"\x03" * 32,
    b"\x04" * 32,
)

DESTINATION = b"\x05" * 32

OTHER = b"\x06" * 32


def make_tunnel():
    return Tunnel(
        route=TunnelRoute(
            source_node_id=SOURCE,
            relay_node_ids=RELAYS,
            destination_node_id=DESTINATION,
        )
    )


def make_storage(node_id, tunnel):

    storage = TunnelStorage(
        node_id
    )

    entry = storage.add(
        tunnel
    )

    for node_id in tunnel.route.nodes[1:]:

        entry.state_machine.confirm_node(
            node_id
        )

    entry.state_machine.activate()

    return storage, entry


@pytest.fixture
def context():

    tunnel = make_tunnel()

    source_storage, source_entry = (
        make_storage(
            SOURCE,
            tunnel,
        )
    )

    destination_storage, destination_entry = (
        make_storage(
            DESTINATION,
            tunnel,
        )
    )

    source_deliver = AsyncMock(
        return_value=True
    )

    destination_deliver = AsyncMock(
        return_value=True
    )

    async def source_send(tunnel_id, data):

        accepted = await destination.handle_data(
            destination_entry,
            data,
        )

        if not accepted:
            raise ApplicationMessageError(
                "Destination rejected data"
            )

        return b"\x01" * 16

    async def destination_send(tunnel_id, data):

        accepted = await source.handle_data(
            source_entry,
            data,
        )

        if not accepted:
            raise ApplicationMessageError(
                "Source rejected data"
            )

        return b"\x02" * 16

    source = ApplicationMessageManager(
        storage=source_storage,
        send=source_send,
        deliver=source_deliver,
        ack_timeout=0.5,
    )

    destination = ApplicationMessageManager(
        storage=destination_storage,
        send=destination_send,
        deliver=destination_deliver,
        ack_timeout=0.5,
    )

    return (
        tunnel,
        source,
        destination,
        source_entry,
        destination_entry,
        source_deliver,
        destination_deliver,
    )


async def test_forward_message(context):

    tunnel, source, destination, _, _, _, deliver = (
        context
    )

    ack = await source.send_message(
        tunnel.tunnel_id,
        b"hello",
    )

    assert ack["sender_node_id"] == DESTINATION

    assert ack["recipient_node_id"] == SOURCE

    deliver.assert_awaited_once()

    message = deliver.await_args.args[1]

    assert message["content"] == b"hello"

    assert message["message_id"] == ack["message_id"]

    assert source.pending_count == 0

    await source.close()
    await destination.close()


async def test_backward_message(context):

    tunnel, source, destination, _, _, deliver, _ = (
        context
    )

    ack = await destination.send_message(
        tunnel.tunnel_id,
        b"response",
    )

    assert ack["sender_node_id"] == SOURCE

    assert ack["recipient_node_id"] == DESTINATION

    assert (
        deliver.await_args.args[1]["content"]
        == b"response"
    )

    await source.close()
    await destination.close()


async def test_multiple_messages(context):

    tunnel, source, destination, _, _, _, deliver = (
        context
    )

    ids = set()

    for index in range(5):

        ack = await source.send_message(
            tunnel.tunnel_id,
            f"message-{index}".encode(),
        )

        ids.add(
            ack["message_id"]
        )

    assert len(ids) == 5

    assert deliver.await_count == 5

    assert source.pending_count == 0

    await source.close()
    await destination.close()


async def test_custom_message_id(context):

    tunnel, source, destination, *_ = context

    message_id = b"\xaa" * 16

    ack = await source.send_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=message_id,
    )

    assert ack["message_id"] == message_id

    await source.close()
    await destination.close()


async def test_concurrent_messages(context):

    tunnel, source, destination, _, _, _, deliver = (
        context
    )

    results = await asyncio.gather(
        *(
            source.send_message(
                tunnel.tunnel_id,
                f"message-{index}".encode(),
            )
            for index in range(5)
        )
    )

    assert len({
        ack["message_id"]
        for ack in results
    }) == 5

    assert deliver.await_count == 5

    assert source.pending_count == 0

    await source.close()
    await destination.close()


async def test_ack_timeout(context):

    tunnel, source, destination, *_ = context

    source.ack_timeout = 0.02

    source.send = AsyncMock(
        return_value=b"\x01" * 16
    )

    with pytest.raises(ApplicationAckTimeout):

        await source.send_message(
            tunnel.tunnel_id,
            b"no-ack",
        )

    assert source.pending_count == 0

    await source.close()
    await destination.close()


async def test_send_failure_cleanup(context):

    tunnel, source, destination, *_ = context

    source.send = AsyncMock(
        side_effect=ApplicationMessageError(
            "Transport failure"
        )
    )

    with pytest.raises(ApplicationMessageError):

        await source.send_message(
            tunnel.tunnel_id,
            b"failed-message",
        )

    assert source.pending_count == 0

    await source.close()
    await destination.close()


async def test_application_rejection(context):

    tunnel, source, destination, _, _, _, deliver = (
        context
    )

    deliver.return_value = False

    with pytest.raises(ApplicationMessageError):

        await source.send_message(
            tunnel.tunnel_id,
            b"rejected",
        )

    deliver.assert_awaited_once()

    assert source.pending_count == 0

    await source.close()
    await destination.close()


@pytest.mark.parametrize(
    "sender,recipient",
    [
        (OTHER, DESTINATION),
        (SOURCE, OTHER),
    ],
    ids=[
        "wrong_sender",
        "wrong_recipient",
    ],
)
async def test_invalid_endpoints(
    context,
    sender,
    recipient,
):

    _, source, destination, _, entry, _, deliver = (
        context
    )

    message = create_app_message(
        sender_node_id=sender,
        recipient_node_id=recipient,
        content=b"forged",
    )

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    assert not await destination.handle_data(
        entry,
        encoded,
    )

    deliver.assert_not_awaited()

    await source.close()
    await destination.close()


async def test_unknown_ack_ignored(context):

    _, source, destination, entry, *_ = context

    message = create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content=b"unknown-message",
    )

    ack = create_app_ack(
        message
    )

    encoded = encode_app_message(
        MessageType.APP_ACK,
        ack,
    )

    assert await source.handle_data(
        entry,
        encoded,
    )

    assert source.pending_count == 0

    await source.close()
    await destination.close()


async def test_malformed_data(context):

    _, source, destination, _, entry, _, deliver = (
        context
    )

    assert not await destination.handle_data(
        entry,
        b"invalid-data",
    )

    deliver.assert_not_awaited()

    await source.close()
    await destination.close()


async def test_unknown_tunnel(context):

    _, source, destination, *_ = context

    with pytest.raises(ApplicationMessageError):

        await source.send_message(
            b"\xff" * 16,
            b"hello",
        )

    await source.close()
    await destination.close()


async def test_relay_cannot_send():

    tunnel = make_tunnel()

    storage, _ = make_storage(
        RELAYS[0],
        tunnel,
    )

    send = AsyncMock()

    manager = ApplicationMessageManager(
        storage=storage,
        send=send,
        deliver=AsyncMock(),
    )

    with pytest.raises(ApplicationMessageError):

        await manager.send_message(
            tunnel.tunnel_id,
            b"forged-message",
        )

    send.assert_not_awaited()

    await manager.close()


async def test_inactive_tunnel(context):

    tunnel, source, destination, entry, *_ = (
        context
    )

    entry.state_machine.mark_degraded(
        "test_failure"
    )

    with pytest.raises(ApplicationMessageError):

        await source.send_message(
            tunnel.tunnel_id,
            b"hello",
        )

    await source.close()
    await destination.close()


async def test_closed_manager(context):

    tunnel, source, destination, *_ = context

    await source.close()

    with pytest.raises(ApplicationMessageError):

        await source.send_message(
            tunnel.tunnel_id,
            b"hello",
        )

    await destination.close()


async def test_duplicate_pending_message(context):

    tunnel, source, destination, *_ = context

    started = asyncio.Event()
    release = asyncio.Event()

    async def blocked_send(tunnel_id, data):

        started.set()

        await release.wait()

    source.send = blocked_send

    message_id = b"\x99" * 16

    task = asyncio.create_task(
        source.send_message(
            tunnel.tunnel_id,
            b"first",
            message_id=message_id,
        )
    )

    try:

        await asyncio.wait_for(
            started.wait(),
            timeout=1,
        )

        with pytest.raises(ApplicationMessageError):

            await source.send_message(
                tunnel.tunnel_id,
                b"second",
                message_id=message_id,
            )

    finally:

        task.cancel()

        await asyncio.gather(
            task,
            return_exceptions=True,
        )

        await source.close()
        await destination.close()

    assert source.pending_count == 0


async def test_cleanup_interrupts_pending(context):

    tunnel, source, destination, entry, *_ = (
        context
    )

    started = asyncio.Event()

    async def send_without_ack(tunnel_id, data):

        started.set()

        return b"\x01" * 16

    source.send = send_without_ack

    task = asyncio.create_task(
        source.send_message(
            tunnel.tunnel_id,
            b"pending-message",
        )
    )

    await asyncio.wait_for(
        started.wait(),
        timeout=1,
    )

    entry.state_machine.mark_degraded(
        "test_failure"
    )

    source.cleanup()

    with pytest.raises(ApplicationMessageError):

        await task

    assert source.pending_count == 0

    await source.close()
    await destination.close()


async def test_ack_has_original_message_id(context):

    tunnel, source, destination, *_ = context

    original_send = destination.send

    captured = []

    async def capture_ack(tunnel_id, data):

        message_type, payload = (
            decode_app_message(data)
        )

        captured.append(
            (message_type, payload)
        )

        return await original_send(
            tunnel_id,
            data,
        )

    destination.send = capture_ack

    message_id = b"\x77" * 16

    await source.send_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=message_id,
    )

    assert len(captured) == 1

    message_type, ack = captured[0]

    assert message_type == MessageType.APP_ACK

    assert ack["message_id"] == message_id

    assert "content" not in ack

    await source.close()
    await destination.close()


async def test_close_interrupts_pending(context):

    tunnel, source, destination, *_ = context

    started = asyncio.Event()

    async def send_without_ack(tunnel_id, data):

        started.set()

        return b"\x01" * 16

    source.send = send_without_ack

    task = asyncio.create_task(
        source.send_message(
            tunnel.tunnel_id,
            b"pending-message",
        )
    )

    await asyncio.wait_for(
        started.wait(),
        timeout=1,
    )

    await source.close()

    with pytest.raises(ApplicationMessageError):

        await task

    assert source.pending_count == 0

    await destination.close()