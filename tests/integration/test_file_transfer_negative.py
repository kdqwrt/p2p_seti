import asyncio
import hashlib
import os

import pytest

from p2p.file_transfer.manager import (
    FileTransferRejected,
)

from p2p.file_transfer.models import (
    FileTransferError,
    FileTransferState,
)

from p2p.file_transfer.messages import (
    FileMessageType,
    encode_file_message,
    decode_file_message,
    calculate_chunk_count,
)

from test_file_network_ake import (
    file_nodes,
    create_file_tunnel,
    assert_received_file,
)


pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize(
    "ack_type",
    [
        FileMessageType.FILE_META_ACK,
        FileMessageType.FILE_CHUNK_ACK,
        FileMessageType.FILE_COMPLETE_ACK,
    ],
)
async def test_real_lost_ack(
    file_nodes,
    tmp_path,
    monkeypatch,
    ack_type,
):
    """Recover from a lost application-level ACK."""

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    sender = nodes[0].file_manager
    receiver = nodes[4].file_manager

    sender.ack_timeout = 3.0

    original_send = receiver._send

    dropped = False

    async def send_with_loss(peer, encoded):

        nonlocal dropped

        message_type, payload = decode_file_message(
            encoded
        )

        if message_type == ack_type and not dropped:

            dropped = True

            return

        await original_send(peer, encoded)

    monkeypatch.setattr(
        receiver,
        "_send",
        send_with_loss,
    )

    data = os.urandom(60000)

    source = tmp_path / "lost_ack.bin"

    source.write_bytes(data)

    result = await asyncio.wait_for(
        nodes[0].send_file(
            tunnel.tunnel_id,
            source,
        ),
        timeout=90,
    )

    assert dropped

    assert result.retries >= 1

    assert_received_file(
        nodes[4],
        result,
        data,
    )

    assert len(
        nodes[4].get_received_files()
    ) == 1

    if ack_type == FileMessageType.FILE_CHUNK_ACK:

        transfer = receiver.storage.get(
            nodes[0].identity.node_id,
            result.transfer_id,
        )

        assert transfer is not None

        assert transfer.duplicate_chunks >= 1

        assert transfer.received_bytes == len(data)

    assert receiver.storage.active_count == 0


async def test_real_corrupted_file(
    file_nodes,
    tmp_path,
    monkeypatch,
):
    """Reject modified content before final publication."""

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    sender = nodes[0].file_manager

    original_send = sender._send

    corrupted = False

    async def send_corrupted(peer, encoded):

        nonlocal corrupted

        message_type, payload = decode_file_message(
            encoded
        )

        if (
            message_type == FileMessageType.FILE_CHUNK
            and payload["chunk_index"] == 0
            and not corrupted
        ):

            payload = dict(payload)

            data = payload["data"]

            payload["data"] = (
                bytes([data[0] ^ 1])
                + data[1:]
            )

            encoded = encode_file_message(
                message_type,
                payload,
            )

            corrupted = True

        await original_send(
            peer,
            encoded,
        )

    monkeypatch.setattr(
        sender,
        "_send",
        send_corrupted,
    )

    source = tmp_path / "corrupted.bin"

    source.write_bytes(
        os.urandom(60000)
    )

    with pytest.raises(FileTransferRejected):

        await asyncio.wait_for(
            nodes[0].send_file(
                tunnel.tunnel_id,
                source,
            ),
            timeout=60,
        )

    assert corrupted

    assert nodes[4].get_received_files() == []

    transfers = nodes[4].get_file_transfers()

    assert len(transfers) == 1

    assert transfers[0]["state"] == "FAILED"

    assert nodes[4].file_storage.active_count == 0

    assert not list(
        nodes[4].file_storage.partial_dir.glob("*.part")
    )


async def test_real_receiver_size_limit(
    file_nodes,
    tmp_path,
):
    """Reject metadata exceeding receiver limits."""

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    nodes[4].file_storage.max_file_size = 1024

    source = tmp_path / "oversized.bin"

    source.write_bytes(
        os.urandom(1025)
    )

    with pytest.raises(FileTransferRejected):

        await asyncio.wait_for(
            nodes[0].send_file(
                tunnel.tunnel_id,
                source,
            ),
            timeout=60,
        )

    assert nodes[4].get_received_files() == []

    assert nodes[4].file_storage.active_count == 0

    assert not list(
        nodes[4].file_storage.partial_dir.glob("*.part")
    )


async def test_real_incomplete_transfer_cleanup(
    file_nodes,
):
    """Delete an incomplete transfer after inactivity."""

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    sender = nodes[0]

    receiver = nodes[4]

    transfer_id = os.urandom(16)

    data = b"x" * 60000

    chunk_size = 49152

    metadata = {
        "transfer_id": transfer_id,

        "filename": "incomplete.bin",

        "file_size": len(data),

        "sha256": hashlib.sha256(data).digest(),

        "chunk_size": chunk_size,

        "chunk_count": calculate_chunk_count(
            len(data),
            chunk_size,
        ),
    }

    await sender.send_e2e_data(
        tunnel.tunnel_id,

        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
        ),
    )

    await sender.send_e2e_data(
        tunnel.tunnel_id,

        encode_file_message(
            FileMessageType.FILE_CHUNK,
            {
                "transfer_id": transfer_id,
                "chunk_index": 0,
                "data": data[:chunk_size],
            },
        ),
    )

    transfer = receiver.file_storage.get(
        sender.identity.node_id,
        transfer_id,
    )

    assert transfer is not None

    assert transfer.partial_path.exists()

    assert transfer.received_bytes == chunk_size

    assert not transfer.all_chunks_received

    transfer.last_activity -= (
        receiver.config.file_timeout_seconds + 1
    )

    expired = await (
        receiver.file_manager.cleanup_expired()
    )

    assert expired == 1

    assert transfer.state == FileTransferState.EXPIRED

    assert not transfer.partial_path.exists()

    assert receiver.file_storage.active_count == 0

    assert receiver.get_received_files() == []


async def test_real_conflicting_duplicate(
    file_nodes,
):
    """Reject a duplicate containing different bytes."""

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    sender = nodes[0]

    receiver = nodes[4]

    manager = sender.file_manager

    transfer_id = os.urandom(16)

    data = b"x" * 1024

    metadata = {
        "transfer_id": transfer_id,

        "filename": "duplicate.bin",

        "file_size": len(data),

        "sha256": hashlib.sha256(data).digest(),

        "chunk_size": 1024,

        "chunk_count": 1,
    }

    await manager._exchange(
        receiver.identity.node_id,

        FileMessageType.FILE_META,

        FileMessageType.FILE_META_ACK,

        metadata,
    )

    payload = {
        "transfer_id": transfer_id,

        "chunk_index": 0,

        "data": data,
    }

    await manager._exchange(
        receiver.identity.node_id,

        FileMessageType.FILE_CHUNK,

        FileMessageType.FILE_CHUNK_ACK,

        payload,

        chunk_index=0,
    )

    conflicting = dict(payload)

    conflicting["data"] = b"y" * 1024

    with pytest.raises(FileTransferRejected):

        await manager._exchange(
            receiver.identity.node_id,

            FileMessageType.FILE_CHUNK,

            FileMessageType.FILE_CHUNK_ACK,

            conflicting,

            chunk_index=0,
        )

    transfer = receiver.file_storage.get(
        sender.identity.node_id,
        transfer_id,
    )

    assert transfer is not None

    assert transfer.received_bytes == 1024

    assert transfer.partial_path.read_bytes() == data

    await manager._exchange(
        receiver.identity.node_id,

        FileMessageType.FILE_COMPLETE,

        FileMessageType.FILE_COMPLETE_ACK,

        {
            "transfer_id": transfer_id,
        },
    )

    assert len(receiver.get_received_files()) == 1


async def test_relay_cannot_send_file(
    file_nodes,
    tmp_path,
):
    """A relay must not act as a file service endpoint."""

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    source = tmp_path / "relay.bin"

    source.write_bytes(b"test")

    for relay in nodes[1:-1]:

        assert relay.file_manager is None

        with pytest.raises(FileTransferError):

            await relay.send_file(
                tunnel.tunnel_id,
                source,
            )


async def test_receiver_disabled_service(
    file_nodes,
    tmp_path,
    monkeypatch,
):
    """Reject file messages when the service is unavailable."""

    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    receiver = nodes[4]

    original_manager = receiver.file_manager

    monkeypatch.setattr(
        receiver,
        "file_manager",
        None,
    )

    nodes[0].file_manager.ack_timeout = 2.0

    nodes[0].file_manager.max_retries = 1

    source = tmp_path / "disabled.bin"

    source.write_bytes(b"test")

    try:

        # The E2E transport can raise its own
        # delivery error before an ACK timeout.
        from p2p.tunnel.e2e import E2EError
        from p2p.tunnel.data_plane import TunnelDataError
        from p2p.transport.connection import RpcError

        with pytest.raises((
            FileTransferError,
            E2EError,
            TunnelDataError,
            RpcError,
            TimeoutError,
        )):

            await asyncio.wait_for(
                nodes[0].send_file(
                    tunnel.tunnel_id,
                    source,
                ),
                timeout=30,
            )

        assert original_manager.list_received_files() == []

        assert original_manager.storage.active_count == 0

    finally:

        receiver.file_manager = original_manager