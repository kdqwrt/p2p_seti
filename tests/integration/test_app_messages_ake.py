import asyncio
from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType

from p2p.tunnel.app_messages import (
    create_app_message,
    encode_app_message,
    decode_app_message,
)

from p2p.tunnel.app_manager import (
    ApplicationMessageError,
    ApplicationAckTimeout,
)

from p2p.tunnel.data_plane import TunnelDataError

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    decode_e2e_message,
)

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
)

from test_tunnel_build_ake import (
    tunnel_nodes,
    build_fixed_route,
    assert_all_active,
)

from test_tunnel_data_ake import (
    trace_transmissions,
)


pytestmark = pytest.mark.asyncio


def install_app_handlers(nodes):

    handlers = []

    for node in nodes:

        handler = AsyncMock(
            return_value=True
        )

        node.set_app_delivery_handler(
            handler
        )

        handlers.append(handler)

    return handlers


async def prepare_app_tunnel(nodes):

    tunnel = await build_fixed_route(
        nodes
    )

    await nodes[0].establish_tunnel_e2e(
        tunnel.tunnel_id
    )

    assert nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    assert nodes[-1].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    return tunnel


@pytest.mark.parametrize(
    "sender_index,recipient_index",
    [
        (0, 4),
        (4, 0),
    ],
    ids=[
        "forward",
        "backward",
    ],
)
async def test_real_app_delivery(
    tunnel_nodes,
    sender_index,
    recipient_index,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    content = "Защищённое сообщение".encode(
        "utf-8"
    )

    ack = await nodes[sender_index].send_app_message(
        tunnel.tunnel_id,
        content,
    )

    assert (
        ack["sender_node_id"]
        == nodes[recipient_index].identity.node_id
    )

    assert (
        ack["recipient_node_id"]
        == nodes[sender_index].identity.node_id
    )

    handlers[recipient_index].assert_awaited_once()

    received = (
        handlers[recipient_index]
        .await_args.args[1]
    )

    assert received["content"] == content

    assert (
        received["message_id"]
        == ack["message_id"]
    )

    for index, handler in enumerate(handlers):

        if index != recipient_index:

            handler.assert_not_awaited()


async def test_real_app_ack_message_id(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    message_id = b"\xaa" * 16

    ack = await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"hello",
        message_id=message_id,
    )

    assert ack["message_id"] == message_id

    received = handlers[4].await_args.args[1]

    assert received["message_id"] == message_id

    assert "content" not in ack

    assert nodes[0].app_manager.pending_count == 0


async def test_real_app_encrypted_route(
    tunnel_nodes,
    monkeypatch,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    marker = (
        b"SECRET_APP_MESSAGE_SPRINT_5_2026"
    )

    message_id = b"\xab" * 16

    ack = await nodes[0].send_app_message(
        tunnel.tunnel_id,
        marker,
        message_id=message_id,
    )

    assert ack["message_id"] == message_id

    assert len(transmissions) == 8

    forward = [
        item
        for item in transmissions
        if item[2]["direction"] == FORWARD
    ]

    backward = [
        item
        for item in transmissions
        if item[2]["direction"] == BACKWARD
    ]

    assert len(forward) == 4
    assert len(backward) == 4

    node_ids = [
        node.identity.node_id
        for node in nodes
    ]

    assert [
        (sender, recipient)
        for sender, recipient, _ in forward
    ] == list(
        zip(
            node_ids[:-1],
            node_ids[1:],
        )
    )

    reversed_ids = list(
        reversed(node_ids)
    )

    assert [
        (sender, recipient)
        for sender, recipient, _ in backward
    ] == list(
        zip(
            reversed_ids[:-1],
            reversed_ids[1:],
        )
    )

    assert [
        payload["hop_index"]
        for _, _, payload in forward
    ] == [1, 2, 3, 4]

    assert [
        payload["hop_index"]
        for _, _, payload in backward
    ] == [3, 2, 1, 0]

    for direction_packets in (
        forward,
        backward,
    ):

        ciphertexts = {
            payload["ciphertext"]
            for _, _, payload in direction_packets
        }

        # Все relay передают один и тот же
        # сквозной шифртекст.
        assert len(ciphertexts) == 1

        for _, _, payload in direction_packets:

            wire = payload["ciphertext"]

            assert marker not in wire

            message_type, decoded = (
                decode_e2e_message(wire)
            )

            assert (
                message_type
                == E2EMessageType.DATA
            )

            assert marker not in decoded["packet"]

    assert (
        forward[0][2]["ciphertext"]
        != backward[0][2]["ciphertext"]
    )

    assert (
        handlers[4].await_args.args[1]["content"]
        == marker
    )

    for node in nodes[1:-1]:

        assert not node.is_tunnel_e2e_established(
            tunnel.tunnel_id
        )

        assert node.e2e_sessions.get(
            tunnel.tunnel_id
        ) is None


async def test_real_app_ack_is_application_message(
    tunnel_nodes,
    monkeypatch,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    original_send = nodes[4].app_manager.send

    captured = []

    async def capture_send(tunnel_id, plaintext):

        message_type, payload = (
            decode_app_message(
                plaintext
            )
        )

        captured.append(
            (message_type, payload)
        )

        return await original_send(
            tunnel_id,
            plaintext,
        )

    monkeypatch.setattr(
        nodes[4].app_manager,
        "send",
        capture_send,
    )

    ack = await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"hello",
    )

    assert len(captured) == 1

    message_type, payload = captured[0]

    assert message_type == MessageType.APP_ACK

    assert payload == ack


async def test_real_app_multiple_messages(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    message_ids = set()

    for index in range(5):

        content = f"message-{index}".encode()

        ack = await nodes[0].send_app_message(
            tunnel.tunnel_id,
            content,
        )

        message_ids.add(
            ack["message_id"]
        )

    assert len(message_ids) == 5

    assert handlers[4].await_count == 5

    assert nodes[0].app_manager.pending_count == 0


async def test_real_app_concurrent_messages(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    results = await asyncio.gather(
        *(
            nodes[0].send_app_message(
                tunnel.tunnel_id,
                f"parallel-{index}".encode(),
            )
            for index in range(3)
        )
    )

    assert len({
        ack["message_id"]
        for ack in results
    }) == 3

    assert handlers[4].await_count == 3

    assert nodes[0].app_manager.pending_count == 0


async def test_real_app_bidirectional_exchange(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    forward_ack, backward_ack = (
        await asyncio.gather(

            nodes[0].send_app_message(
                tunnel.tunnel_id,
                b"forward-message",
            ),

            nodes[4].send_app_message(
                tunnel.tunnel_id,
                b"backward-message",
            ),
        )
    )

    assert (
        forward_ack["sender_node_id"]
        == nodes[4].identity.node_id
    )

    assert (
        backward_ack["sender_node_id"]
        == nodes[0].identity.node_id
    )

    assert (
        handlers[4].await_args.args[1]["content"]
        == b"forward-message"
    )

    assert (
        handlers[0].await_args.args[1]["content"]
        == b"backward-message"
    )

    assert nodes[0].app_manager.pending_count == 0

    assert nodes[4].app_manager.pending_count == 0


async def test_real_app_requires_e2e(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await build_fixed_route(nodes)

    with pytest.raises(
        ApplicationMessageError
    ):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"without-e2e",
        )

    handlers[4].assert_not_awaited()


async def test_real_app_relay_cannot_send(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    with pytest.raises(
        ApplicationMessageError
    ):

        await nodes[2].send_app_message(
            tunnel.tunnel_id,
            b"relay-message",
        )


@pytest.mark.parametrize(
    "field",
    [
        "sender_node_id",
        "recipient_node_id",
    ],
)
async def test_real_app_forged_endpoints(
    tunnel_nodes,
    field,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    message = create_app_message(
        sender_node_id=nodes[0].identity.node_id,
        recipient_node_id=nodes[4].identity.node_id,
        content=b"forged-message",
    )

    message[field] = (
        nodes[2].identity.node_id
    )

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    with pytest.raises(TunnelDataError):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            encoded,
        )

    handlers[4].assert_not_awaited()


async def test_real_app_malformed_payload(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    with pytest.raises(TunnelDataError):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            b"invalid-app-message",
        )

    handlers[4].assert_not_awaited()


async def test_real_app_delivery_rejected(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    handlers[4].return_value = False

    with pytest.raises(TunnelDataError):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"rejected-message",
        )

    handlers[4].assert_awaited_once()

    assert nodes[0].app_manager.pending_count == 0


async def test_real_app_missing_handler(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    tunnel = await prepare_app_tunnel(nodes)

    with pytest.raises(TunnelDataError):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"no-handler",
        )

    assert nodes[0].app_manager.pending_count == 0


async def test_real_app_missing_ack(
    tunnel_nodes,
    monkeypatch,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    async def drop_ack(tunnel_id, plaintext):

        message_type, _ = decode_app_message(
            plaintext
        )

        assert message_type == MessageType.APP_ACK

        # Имитируем потерю прикладного ACK.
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
            b"delivered-without-ack",
        )

    handlers[4].assert_awaited_once()

    assert nodes[0].app_manager.pending_count == 0


async def test_real_app_wrong_ack_id(
    tunnel_nodes,
    monkeypatch,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    original_send = nodes[4].app_manager.send

    async def modify_ack(tunnel_id, plaintext):

        message_type, payload = (
            decode_app_message(
                plaintext
            )
        )

        assert message_type == MessageType.APP_ACK

        payload["message_id"] = b"\xff" * 16

        modified = encode_app_message(
            message_type,
            payload,
        )

        return await original_send(
            tunnel_id,
            modified,
        )

    monkeypatch.setattr(
        nodes[4].app_manager,
        "send",
        modify_ack,
    )

    nodes[0].app_manager.ack_timeout = 2.0

    with pytest.raises(ApplicationAckTimeout):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"wrong-ack-id",
            message_id=b"\xaa" * 16,
        )

    handlers[4].assert_awaited_once()

    assert nodes[0].app_manager.pending_count == 0


@pytest.mark.parametrize(
    "relay_index",
    [1, 2, 3],
    ids=[
        "first_relay",
        "second_relay",
        "third_relay",
    ],
)
async def test_real_app_relay_unavailable(
    tunnel_nodes,
    relay_index,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    await nodes[relay_index].stop()

    with pytest.raises(
        (
            TunnelDataError,
            ApplicationAckTimeout,
        )
    ):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"relay-unavailable",
        )

    handlers[4].assert_not_awaited()

    assert nodes[0].app_manager.pending_count == 0


async def test_real_app_inactive_tunnel(
    tunnel_nodes,
):

    nodes = tunnel_nodes

    handlers = install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    entry = nodes[0].tunnel_storage.require(
        tunnel.tunnel_id
    )

    entry.state_machine.mark_degraded(
        "test_failure"
    )

    with pytest.raises(
        ApplicationMessageError
    ):

        await nodes[0].send_app_message(
            tunnel.tunnel_id,
            b"inactive-tunnel",
        )

    handlers[4].assert_not_awaited()


async def test_real_app_secure_logging(
    tunnel_nodes,
    caplog,
):

    nodes = tunnel_nodes

    install_app_handlers(nodes)

    tunnel = await prepare_app_tunnel(nodes)

    caplog.set_level("INFO")

    marker = (
        b"CONFIDENTIAL_APP_CONTENT_2026"
    )

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        marker,
    )

    assert marker.decode() not in caplog.text

    assert marker.hex() not in caplog.text

    assert (
        "event=app_message_received"
        in caplog.text
    )

    assert (
        "event=app_message_acknowledged"
        in caplog.text
    )