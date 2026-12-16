"""Sprint 7: integration tests for the file service."""

from dataclasses import replace

import socket

import pytest

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.file_transfer.manager import FileTransferManager
from p2p.file_transfer.storage import FileTransferStorage


def free_port() -> int:
    with socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM,
    ) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def config(tmp_path):
    return NodeConfig(
        node_state_dir=str(tmp_path / "state"),
        listen_host="127.0.0.1",
        listen_port=free_port(),
        bootstrap_peers=[],
        node_id_bits=256,
        k_bucket_size=4,
        alpha=3,
        connect_timeout_ms=3000,
        read_timeout_ms=5000,
        ping_timeout_ms=5000,
        max_frame_payload=65536,
        protocol_version=1,
        log_level="INFO",
        log_file=str(tmp_path / "node.log"),
        transport_mode="ake",
        ake_max_packet=65536,
        ake_max_message=60000,
        ake_handshake_timeout_ms=5000,
        file_transfer_enabled=True,
    )


@pytest.mark.asyncio
async def test_enabled_file_service(config):

    node = Node(config)

    try:
        assert isinstance(
            node.file_manager,
            FileTransferManager,
        )

        assert isinstance(
            node.file_storage,
            FileTransferStorage,
        )

        assert node.file_storage.root.is_dir()

        assert node.file_storage.partial_dir.is_dir()

        assert node.get_received_files() == []

        assert node.get_file_transfers() == []

        await node.start()

        assert node._file_maintenance_task is not None

        assert not node._file_maintenance_task.done()

    finally:
        await node.stop()

    assert node._file_maintenance_task is None

    assert node.file_manager._closed


@pytest.mark.asyncio
async def test_disabled_file_service(config):

    config = replace(
        config,
        file_transfer_enabled=False,
    )

    node = Node(config)

    try:
        assert node.file_manager is None

        assert node.file_storage is None

        await node.start()

        assert node._file_maintenance_task is None

        assert node.get_received_files() == []

        assert node.get_file_transfers() == []

    finally:
        await node.stop()


@pytest.mark.asyncio
async def test_file_service_settings_propagated(config):

    config = replace(
        config,
        file_chunk_size=4096,
        file_max_size=1024 * 1024,
        file_timeout_seconds=60,
        file_ack_timeout_ms=3000,
        file_max_retries=5,
        file_max_active_transfers=3,
    )

    node = Node(config)

    try:
        manager = node.file_manager
        storage = node.file_storage

        assert manager is not None

        assert storage is not None

        assert manager.chunk_size == 4096

        assert manager.max_file_size == 1024 * 1024

        assert manager.ack_timeout == 3.0

        assert manager.max_retries == 5

        assert manager.max_active_transfers == 3

        assert storage.max_file_size == 1024 * 1024

        assert storage.max_chunk_size == 4096

        assert storage.timeout_seconds == 60

        assert storage.max_active_transfers == 3

    finally:
        await node.stop()