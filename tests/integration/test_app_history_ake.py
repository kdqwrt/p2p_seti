import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.app_messages import (
    encode_app_message,
)

from p2p.tunnel.app_manager import (
    ApplicationAckTimeout,
)

from p2p.tunnel.app_storage import (
    ApplicationMessageStorage,
    AppMessageConflictError,
    MessageDirection,
    MessageStatus,
)

from p2p.tunnel.data_plane import TunnelDataError

from test_tunnel_build_ake import (
    tunnel_nodes,
    build_fixed_route,
)

from test_app_messages_ake import (
    install_app_handlers,
    prepare_app_tunnel,
)


pytestmark = pytest.mark.asyncio

MESSAGE_ID = b"\xaa" * 16


async def test_real_message_databases_created(
    tunnel_nodes,
):

    for node in tunnel_nodes:

        assert node.app_storage is not None

        assert node.app_storage.path.exists()

        assert (
            node.app_storage.local_node_id
            == node.identity.node_id
        )

        assert node.get_message_history() == ()


async def test_real_outgoing_history(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=MESSAGE_ID,
    )

    records = nodes[0].get_message_history()

    assert len(records) == 1

    record = records[0]

    assert record.message_id == MESSAGE_ID

    assert record.content == b"hello"

    assert record.status == MessageStatus.DELIVERED

    assert record.direction == MessageDirection.OUTGOING

    assert record.sender_node_id == nodes[0].identity.node_id

    assert record.recipient_node_id == nodes[4].identity.node_id


async def test_real_incoming_history(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=MESSAGE_ID,
    )

    records = nodes[4].get_message_history()

    assert len(records) == 1

    record = records[0]

    assert record.message_id == MESSAGE_ID

    assert record.content == b"hello"

    assert record.status == MessageStatus.RECEIVED

    assert record.direction == MessageDirection.INCOMING


async def test_real_relays_have_no_message_history(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"confidential-message",
    )

    for node in nodes[1:-1]:

        assert node.get_message_history() == ()


async def test_real_duplicate_delivery(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    for _ in range(2):

        ack = await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"duplicate-message",
            message_id=MESSAGE_ID,
        )

        assert ack["message_id"] == MESSAGE_ID

    handlers[4].assert_awaited_once()

    assert len(nodes[0].get_message_history()) == 1

    assert len(nodes[4].get_message_history()) == 1


async def test_real_duplicate_across_tunnels(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    first = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        first.tunnel_id,
        b"same-message",
        message_id=MESSAGE_ID,
    )

    second = await build_fixed_route(nodes)

    assert first.tunnel_id != second.tunnel_id

    await nodes[0].establish_tunnel_e2e(
        second.tunnel_id
    )

    ack = await nodes[0].send_app_message(
        second.tunnel_id,
        b"same-message",
        message_id=MESSAGE_ID,
    )

    assert ack["message_id"] == MESSAGE_ID

    handlers[4].assert_awaited_once()

    assert len(nodes[0].get_message_history()) == 1

    assert len(nodes[4].get_message_history()) == 1


async def test_real_outgoing_message_conflict(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"original",
        message_id=MESSAGE_ID,
    )

    with pytest.raises(AppMessageConflictError):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"modified",
            message_id=MESSAGE_ID,
        )

    handlers[4].assert_awaited_once()

    assert (
        nodes[0].get_message_history()[0].content
        == b"original"
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("content", b"modified"),
        ("timestamp_ms", 1000),
    ],
    ids=[
        "modified_content",
        "modified_timestamp",
    ],
)
async def test_real_incoming_message_conflict(
    tunnel_nodes,
    field,
    value,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"original",
        message_id=MESSAGE_ID,
    )

    message = (
        nodes[4]
        .get_message_history()[0]
        .to_payload()
    )

    message[field] = value

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    with pytest.raises(TunnelDataError):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            encoded,
        )

    handlers[4].assert_awaited_once()

    records = nodes[4].get_message_history()

    assert len(records) == 1

    assert records[0].content == b"original"


async def test_real_history_after_database_reopen(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"persistent-message",
        message_id=MESSAGE_ID,
    )

    source_storage = ApplicationMessageStorage(
        nodes[0].app_storage.path,
        nodes[0].identity.node_id,
    )

    destination_storage = ApplicationMessageStorage(
        nodes[4].app_storage.path,
        nodes[4].identity.node_id,
    )

    outgoing = source_storage.get(
        nodes[0].identity.node_id,
        MESSAGE_ID,
    )

    incoming = destination_storage.get(
        nodes[0].identity.node_id,
        MESSAGE_ID,
    )

    assert outgoing is not None

    assert incoming is not None

    assert outgoing.content == incoming.content

    assert outgoing.status == MessageStatus.DELIVERED

    assert incoming.status == MessageStatus.RECEIVED


async def test_real_lost_ack_and_retry(
    tunnel_nodes,
    monkeypatch,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    original_send = nodes[4].app_manager.send

    async def drop_ack(tunnel_id, plaintext):

        return b"\x00" * 16

    monkeypatch.setattr(
        nodes[4].app_manager,
        "send",
        drop_ack,
    )

    nodes[0].app_manager.ack_timeout = 2.0

    with pytest.raises(ApplicationAckTimeout):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"retry-message",
            message_id=MESSAGE_ID,
        )

    assert (
        nodes[0].get_message_history()[0].status
        == MessageStatus.UNCONFIRMED
    )

    assert (
        nodes[4].get_message_history()[0].status
        == MessageStatus.RECEIVED
    )

    monkeypatch.setattr(
        nodes[4].app_manager,
        "send",
        original_send,
    )

    nodes[0].app_manager.ack_timeout = 5.0

    second = await build_fixed_route(nodes)

    await nodes[0].establish_tunnel_e2e(
        second.tunnel_id
    )

    ack = await nodes[0].send_app_message(
        second.tunnel_id,
        b"retry-message",
        message_id=MESSAGE_ID,
    )

    assert ack["message_id"] == MESSAGE_ID

    assert (
        nodes[0].get_message_history()[0].status
        == MessageStatus.DELIVERED
    )

    handlers[4].assert_awaited_once()

    assert len(nodes[4].get_message_history()) == 1


async def test_real_bidirectional_history(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"forward",
    )

    await nodes[4].send_app_message(
        tunnel.tunnel_id,
        b"backward",
    )

    for node in (nodes[0], nodes[4]):

        records = node.get_message_history()

        assert len(records) == 2

        assert {
            record.direction
            for record in records
        } == {
            MessageDirection.INCOMING,
            MessageDirection.OUTGOING,
        }


async def test_real_history_filters(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"forward",
    )

    await nodes[4].send_app_message(
        tunnel.tunnel_id,
        b"backward",
    )

    outgoing = nodes[0].get_message_history(
        peer_node_id=nodes[4].identity.node_id,
        direction=MessageDirection.OUTGOING,
    )

    assert len(outgoing) == 1

    assert outgoing[0].content == b"forward"

    incoming = nodes[0].get_message_history(
        peer_node_id=nodes[4].identity.node_id,
        direction=MessageDirection.INCOMING,
    )

    assert len(incoming) == 1

    assert incoming[0].content == b"backward"

    assert nodes[0].get_message_history(
        peer_node_id=nodes[2].identity.node_id,
    ) == ()


async def test_real_rejected_message_history(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    handlers[4].return_value = False

    with pytest.raises(TunnelDataError):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"rejected",
            message_id=MESSAGE_ID,
        )

    assert nodes[4].get_message_history() == ()

    records = nodes[0].get_message_history()

    assert len(records) == 1

    assert records[0].status == MessageStatus.UNCONFIRMED


async def test_real_history_secure_logging(
    tunnel_nodes,
    caplog,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    caplog.set_level("INFO")

    marker = b"PRIVATE_HISTORY_CONTENT_2026"

    for _ in range(2):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            marker,
            message_id=MESSAGE_ID,
        )

    assert marker.decode() not in caplog.text

    assert marker.hex() not in caplog.text

    assert (
        "event=app_message_duplicate"
        in caplog.text
    )