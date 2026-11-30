import asyncio
from unittest.mock import AsyncMock

import pytest

from p2p.node.node import Node

from p2p.tunnel.app_messages import (
    create_app_message,
)

from p2p.tunnel.app_storage import (
    MessageStatus,
)

from test_tunnel_build_ake import (
    make_config,
    get_free_ports,
    build_fixed_route,
)

from test_app_messages_ake import (
    install_app_handlers,
    prepare_app_tunnel,
)


pytestmark = pytest.mark.asyncio

MESSAGE_ID = b"\xaa" * 16


async def test_pending_recovery_after_node_restart(
    tmp_path,
):

    config = make_config(
        tmp_path,
        "restart_node",
        get_free_ports(1)[0],
    )

    node = Node(config)

    await node.start()

    try:

        node_id = node.identity.node_id

        message = create_app_message(
            sender_node_id=node_id,
            recipient_node_id=b"\xff" * 32,
            content=b"pending-message",
            message_id=MESSAGE_ID,
            timestamp_ms=1000,
        )

        node.app_storage.save_outgoing(
            message
        )

        assert (
            node.get_message_history()[0].status
            == MessageStatus.PENDING
        )

    finally:

        await node.stop()

    restarted = Node(config)

    try:

        await restarted.start()

        assert restarted.identity.node_id == node_id

        records = restarted.get_message_history()

        assert len(records) == 1

        assert (
            records[0].status
            == MessageStatus.UNCONFIRMED
        )

        assert records[0].to_payload() == message

    finally:

        await restarted.stop()


@pytest.mark.parametrize(
    "restart_indices",
    [
        (0,),
        (4,),
        (0, 4),
    ],
    ids=[
        "restart_source",
        "restart_destination",
        "restart_both_endpoints",
    ],
)
async def test_deduplication_after_node_restart(
    tmp_path,
    restart_indices,
):

    ports = get_free_ports(5)

    configs = [
        make_config(
            tmp_path,
            f"restart_node_{index}",
            port,
        )
        for index, port in enumerate(ports)
    ]

    nodes = [
        Node(config)
        for config in configs
    ]

    try:

        for node in nodes:

            await node.start()

        handlers = install_app_handlers(
            nodes
        )

        first = await prepare_app_tunnel(
            nodes
        )

        content = b"persistent-message"

        await nodes[0].send_app_message(
            first.tunnel_id,
            content,
            message_id=MESSAGE_ID,
        )

        handlers[4].assert_awaited_once()

        original = (
            nodes[0]
            .get_message_history()[0]
            .to_payload()
        )

        for index in restart_indices:

            old_node_id = (
                nodes[index].identity.node_id
            )

            await nodes[index].stop()

            nodes[index] = Node(
                configs[index]
            )

            await nodes[index].start()

            assert (
                nodes[index].identity.node_id
                == old_node_id
            )

        new_handlers = install_app_handlers(
            nodes
        )

        second = await build_fixed_route(
            nodes
        )

        assert (
            first.tunnel_id
            != second.tunnel_id
        )

        await nodes[0].establish_tunnel_e2e(
            second.tunnel_id
        )

        ack = await nodes[0].send_app_message(
            second.tunnel_id,
            content,
            message_id=MESSAGE_ID,
        )

        assert ack["message_id"] == MESSAGE_ID

        # Повторное сообщение не доставляется
        # приложению после перезапуска.

        new_handlers[4].assert_not_awaited()

        outgoing = nodes[0].get_message_history()

        incoming = nodes[4].get_message_history()

        assert len(outgoing) == 1

        assert len(incoming) == 1

        assert (
            outgoing[0].status
            == MessageStatus.DELIVERED
        )

        assert (
            incoming[0].status
            == MessageStatus.RECEIVED
        )

        assert outgoing[0].to_payload() == original

        assert incoming[0].to_payload() == original

    finally:

        await asyncio.gather(
            *(node.stop() for node in nodes)
        )