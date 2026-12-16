"""Sprint 7: real file transfers over AKE and E2E."""

import asyncio
import hashlib
import os

from dataclasses import replace
from pathlib import Path

import pytest
import pytest_asyncio

from p2p.node.node import Node

from p2p.file_transfer.models import FileTransferError

from p2p.tunnel.messages import FORWARD, BACKWARD

from test_tunnel_build_ake import (
    get_free_ports,
    make_config,
    build_fixed_route,
    assert_all_active,
)

from test_tunnel_e2e_ake import (
    establish_e2e,
    assert_relays_have_no_sessions,
)

from test_tunnel_data_ake import (
    trace_transmissions,
)


pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def file_nodes(tmp_path):

    ports = get_free_ports(5)

    nodes = []

    try:

        for index, port in enumerate(ports):

            config = make_config(
                tmp_path,
                f"file_node_{index + 1}",
                port,
            )

            config = replace(
                config,

                # Enable the file service only
                # on the two tunnel endpoints.
                file_transfer_enabled=index in (0, 4),

                file_chunk_size=49152,

                file_max_size=104857600,

                file_timeout_seconds=300,

                file_ack_timeout_ms=15000,

                file_max_retries=3,

                file_max_active_transfers=8,
            )

            config.validate()

            node = Node(config)

            nodes.append(node)

            await node.start()

        yield nodes

    finally:

        await asyncio.gather(
            *(node.stop() for node in reversed(nodes)),
        )


async def create_file_tunnel(nodes):

    tunnel = await build_fixed_route(nodes)

    assert_all_active(nodes, tunnel)

    await establish_e2e(nodes, tunnel)

    assert_relays_have_no_sessions(
        nodes,
        tunnel.tunnel_id,
    )

    return tunnel


def assert_received_file(
    receiver,
    result,
    expected_data,
):

    files = receiver.get_received_files()

    matching = [
        item
        for item in files
        if item["transfer_id"] == result.transfer_id.hex()
    ]

    assert len(matching) == 1

    item = matching[0]

    path = Path(item["path"])

    assert path.is_file()

    assert path.read_bytes() == expected_data

    assert item["file_size"] == len(expected_data)

    actual_hash = hashlib.sha256(
        path.read_bytes()
    ).digest()

    assert actual_hash == result.sha256

    assert result.successful

    assert result.acknowledged_chunks == result.chunk_count

    assert result.file_size == len(expected_data)

    assert path.resolve().is_relative_to(
        receiver.file_storage.root.resolve()
    )

    return path


# 1. Real transfers with different file sizes.

@pytest.mark.parametrize(
    "size",
    [
        0,
        1,
        1024,
        49151,
        49152,
        49153,
        131072,
        1048576,
    ],
)
async def test_real_file_transfer(
    file_nodes,
    tmp_path,
    size,
):

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    data = os.urandom(size)

    source = tmp_path / f"source_{size}.bin"

    source.write_bytes(data)

    result = await asyncio.wait_for(
        nodes[0].send_file(
            tunnel.tunnel_id,
            source,
        ),
        timeout=120,
    )

    assert_received_file(
        nodes[4],
        result,
        data,
    )

    assert result.sha256 == hashlib.sha256(data).digest()

    assert nodes[4].file_storage.active_count == 0

    assert not list(
        nodes[4].file_storage.partial_dir.glob("*.part")
    )

    for relay in nodes[1:-1]:

        assert relay.file_manager is None

        assert relay.file_storage is None

        assert relay.get_received_files() == []

        assert not relay.is_tunnel_e2e_established(
            tunnel.tunnel_id
        )


# 2. Backward delivery.

async def test_real_backward_file_transfer(
    file_nodes,
    tmp_path,
):

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    source = tmp_path / "backward.bin"

    data = os.urandom(60000)

    source.write_bytes(data)

    result = await asyncio.wait_for(
        nodes[4].send_file(
            tunnel.tunnel_id,
            source,
        ),
        timeout=60,
    )

    assert_received_file(
        nodes[0],
        result,
        data,
    )


# 3. Send by destination NodeID.

async def test_real_send_file_to_peer(
    file_nodes,
    tmp_path,
):

    nodes = file_nodes

    await create_file_tunnel(nodes)

    data = os.urandom(4096)

    source = tmp_path / "send_to.bin"

    source.write_bytes(data)

    result = await asyncio.wait_for(
        nodes[0].send_file_to(
            nodes[4].identity.node_id,
            source,
        ),
        timeout=60,
    )

    assert_received_file(
        nodes[4],
        result,
        data,
    )


# 4. Bidirectional concurrent transfers.

async def test_concurrent_bidirectional_files(
    file_nodes,
    tmp_path,
):

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    data_a = os.urandom(100000)

    data_b = os.urandom(70000)

    source_a = tmp_path / "from_a.bin"

    source_b = tmp_path / "from_b.bin"

    source_a.write_bytes(data_a)

    source_b.write_bytes(data_b)

    result_a, result_b = await asyncio.wait_for(
        asyncio.gather(
            nodes[0].send_file(
                tunnel.tunnel_id,
                source_a,
            ),

            nodes[4].send_file(
                tunnel.tunnel_id,
                source_b,
            ),
        ),
        timeout=90,
    )

    assert_received_file(
        nodes[4],
        result_a,
        data_a,
    )

    assert_received_file(
        nodes[0],
        result_b,
        data_b,
    )

    assert nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    assert nodes[4].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )


# 5. File and ordinary application messages
# must coexist on the same tunnel.

async def test_file_and_text_coexist(
    file_nodes,
    tmp_path,
):

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    received_messages = []

    async def receive_message(entry, message):

        received_messages.append(message)

        return True

    nodes[4].set_app_delivery_handler(
        receive_message
    )

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"SPRINT7_BEFORE_FILE",
    )

    source = tmp_path / "coexist.bin"

    data = os.urandom(60000)

    source.write_bytes(data)

    result = await asyncio.wait_for(
        nodes[0].send_file(
            tunnel.tunnel_id,
            source,
        ),
        timeout=60,
    )

    assert_received_file(
        nodes[4],
        result,
        data,
    )

    await nodes[0].send_app_message(
        tunnel.tunnel_id,
        b"SPRINT7_AFTER_FILE",
    )

    assert len(received_messages) == 2

    assert received_messages[0]["content"] == (
        b"SPRINT7_BEFORE_FILE"
    )

    assert received_messages[1]["content"] == (
        b"SPRINT7_AFTER_FILE"
    )


# 6. Verify actual route and encrypted payload.

async def test_file_encrypted_multihop_route(
    file_nodes,
    tmp_path,
    monkeypatch,
):

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    marker = (
        b"SPRINT7_FILE_SECRET_MARKER_2026"
    )

    data = marker * 2000

    source = tmp_path / "confidential.bin"

    source.write_bytes(data)

    result = await asyncio.wait_for(
        nodes[0].send_file(
            tunnel.tunnel_id,
            source,
        ),
        timeout=60,
    )

    assert_received_file(
        nodes[4],
        result,
        data,
    )

    assert transmissions

    # The marker and filename must not appear
    # in the encrypted tunnel payload.

    for _, _, payload in transmissions:

        ciphertext = payload["ciphertext"]

        assert marker not in ciphertext

        assert b"confidential.bin" not in ciphertext

    packets = {}

    for sender, recipient, payload in transmissions:

        packet_id = payload["packet_id"]

        packets.setdefault(
            packet_id,
            [],
        ).append(
            (sender, recipient, payload)
        )

    forward_packets = 0

    backward_packets = 0

    for packet in packets.values():

        assert len(packet) == 4

        direction = packet[0][2]["direction"]

        assert all(
            payload["direction"] == direction
            for _, _, payload in packet
        )

        if direction == FORWARD:

            ordered_nodes = nodes

            forward_packets += 1

        elif direction == BACKWARD:

            ordered_nodes = list(reversed(nodes))

            backward_packets += 1

        else:

            pytest.fail("Invalid packet direction")

        expected_route = [
            (
                first.identity.node_id,
                second.identity.node_id,
            )
            for first, second in zip(
                ordered_nodes,
                ordered_nodes[1:],
            )
        ]

        actual_route = [
            (sender, recipient)
            for sender, recipient, _ in packet
        ]

        assert actual_route == expected_route

    # META + CHUNKs + COMPLETE.
    minimum_packets = result.chunk_count + 2

    assert forward_packets >= minimum_packets

    assert backward_packets >= minimum_packets

    print(
        f"\nFile bytes: {result.file_size}"
        f"\nChunks: {result.chunk_count}"
        f"\nForward packets: {forward_packets}"
        f"\nBackward packets: {backward_packets}"
        f"\nHop transmissions: {len(transmissions)}"
        f"\nSHA-256: {result.sha256.hex()}"
        f"\nDuration ms: {result.duration_ms:.3f}"
        f"\nGoodput Mbps: {result.goodput_mbps:.6f}"
    )


# 7. No insecure direct fallback.

async def test_file_requires_established_e2e(
    file_nodes,
    tmp_path,
):

    nodes = file_nodes

    source = tmp_path / "no_tunnel.bin"

    source.write_bytes(b"confidential data")

    with pytest.raises(FileTransferError):

        await nodes[0].send_file_to(
            nodes[4].identity.node_id,
            source,
        )

    assert nodes[4].get_received_files() == []