"""Sprint 7: file transfer failover over independent E2E routes."""

import asyncio
import hashlib
import os
import time

from dataclasses import replace

import pytest
import pytest_asyncio

from p2p.node.node import Node

from p2p.file_transfer.messages import (
    FileMessageType,
    decode_file_message,
)

from p2p.tunnel.models import TunnelState

from test_tunnel_build_ake import (
    get_free_ports,
    make_config,
    build_fixed_route,
    assert_all_active,
)

from test_file_network_ake import (
    assert_received_file,
)


pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def failover_nodes(tmp_path):

    ports = get_free_ports(8)

    nodes = []

    try:

        for index, port in enumerate(ports):

            config = make_config(
                tmp_path,
                f"n{index}",
                port,
            )

            config = replace(
                config,
                file_transfer_enabled=index in (0, 7),
                file_chunk_size=49152,
                file_max_size=104857600,
                file_ack_timeout_ms=15000,
                file_max_retries=3,

                # Prevent periodic health checks from
                # interfering with the controlled fault.
                tunnel_health_check_interval_ms=60000,
            )

            config.validate()

            node = Node(config)

            nodes.append(node)

            await node.start()

        yield nodes

    finally:

        await asyncio.gather(
            *(node.stop() for node in reversed(nodes))
        )


async def prepare_independent_routes(nodes):

    source = nodes[0]

    destination = nodes[7]

    primary_nodes = [
        source,
        nodes[1],
        nodes[2],
        nodes[3],
        destination,
    ]

    reserve_nodes = [
        source,
        nodes[4],
        nodes[5],
        nodes[6],
        destination,
    ]

    # Build the reserve first. The newer primary
    # will have more remaining TTL.
    reserve = await build_fixed_route(
        reserve_nodes
    )

    assert_all_active(
        reserve_nodes,
        reserve,
    )

    await source.establish_tunnel_e2e(
        reserve.tunnel_id
    )

    primary = await build_fixed_route(
        primary_nodes
    )

    assert_all_active(
        primary_nodes,
        primary,
    )

    await source.establish_tunnel_e2e(
        primary.tunnel_id
    )

    assert not (
        set(primary.route.relay_node_ids)
        & set(reserve.route.relay_node_ids)
    )

    for tunnel in (primary, reserve):

        assert source.is_tunnel_e2e_established(
            tunnel.tunnel_id
        )

        assert destination.is_tunnel_e2e_established(
            tunnel.tunnel_id
        )

    assert source._select_file_tunnel(
        destination.identity.node_id
    ) == primary.tunnel_id

    return primary, reserve


@pytest.mark.parametrize(
    "victim_index",
    [1, 2, 3],
    ids=[
        "first_relay",
        "middle_relay",
        "last_relay",
    ],
)
async def test_file_transfer_relay_failover(
    failover_nodes,
    tmp_path,
    monkeypatch,
    victim_index,
):

    nodes = failover_nodes

    source = nodes[0]

    destination = nodes[7]

    victim = nodes[victim_index]

    primary, reserve = (
        await prepare_independent_routes(nodes)
    )

    manager = source.file_manager

    receiver = destination.file_manager

    assert manager is not None

    assert receiver is not None

    data = os.urandom(
        49152 * 4 + 128
    )

    path = tmp_path / "failover.bin"

    path.write_bytes(data)

    original_send = manager._send

    original_e2e = source.send_e2e_data

    attempts = []

    transfer_ids = set()

    fault_triggered = False

    fault_at = None

    recovery_at = None

    async def trace_e2e(
        tunnel_id,
        plaintext,
    ):

        message_type, payload = (
            decode_file_message(plaintext)
        )

        attempts.append({
            "tunnel_id": tunnel_id,
            "message_type": message_type,
            "chunk_index": payload.get(
                "chunk_index"
            ),
            "transfer_id": payload[
                "transfer_id"
            ],
        })

        return await original_e2e(
            tunnel_id,
            plaintext,
        )

    async def send_with_fault(
        peer,
        encoded,
    ):

        nonlocal fault_triggered
        nonlocal fault_at
        nonlocal recovery_at

        message_type, payload = (
            decode_file_message(encoded)
        )

        transfer_id = payload[
            "transfer_id"
        ]

        transfer_ids.add(transfer_id)

        if (
            message_type
            == FileMessageType.FILE_CHUNK

            and payload["chunk_index"] == 1

            and not fault_triggered
        ):

            transfer = receiver.storage.get(
                source.identity.node_id,
                transfer_id,
            )

            assert transfer is not None

            # Chunk 0 has already been acknowledged.
            assert transfer.received_chunks == {0}

            assert transfer.received_bytes == 49152

            assert transfer.partial_path.exists()

            # Stop the real TCP server.
            await victim.server.stop()

            # Independently confirm that the port
            # no longer accepts TCP connections.
            with pytest.raises(OSError):

                await asyncio.wait_for(
                    asyncio.open_connection(
                        victim.local_contact.host,
                        victim.local_contact.port,
                    ),
                    timeout=3,
                )

            fault_triggered = True

            fault_at = time.perf_counter()

        await original_send(
            peer,
            encoded,
        )

        if (
            fault_triggered

            and recovery_at is None

            and message_type
            == FileMessageType.FILE_CHUNK

            and payload["chunk_index"] == 1
        ):

            recovery_at = time.perf_counter()

    monkeypatch.setattr(
        source,
        "send_e2e_data",
        trace_e2e,
    )

    monkeypatch.setattr(
        manager,
        "_send",
        send_with_fault,
    )

    result = await asyncio.wait_for(
        source.send_file(
            primary.tunnel_id,
            path,
        ),
        timeout=120,
    )

    assert fault_triggered

    assert fault_at is not None

    assert recovery_at is not None

    assert result.successful

    assert result.retries >= 1

    assert transfer_ids == {
        result.transfer_id
    }

    assert result.sha256 == (
        hashlib.sha256(data).digest()
    )

    assert_received_file(
        destination,
        result,
        data,
    )

    assert len(
        destination.get_received_files()
    ) == 1

    # The unconfirmed chunk must have been attempted
    # on the primary and then sent via the reserve.
    chunk_one_attempts = [
        attempt["tunnel_id"]

        for attempt in attempts

        if (
            attempt["message_type"]
            == FileMessageType.FILE_CHUNK

            and attempt["chunk_index"] == 1
        )
    ]

    assert chunk_one_attempts[0] == (
        primary.tunnel_id
    )

    assert reserve.tunnel_id in (
        chunk_one_attempts[1:]
    )

    # Already acknowledged chunk 0
    # must not be sent again.
    chunk_zero_attempts = [
        attempt

        for attempt in attempts

        if (
            attempt["message_type"]
            == FileMessageType.FILE_CHUNK

            and attempt["chunk_index"] == 0
        )
    ]

    assert len(chunk_zero_attempts) == 1

    assert not source.is_tunnel_e2e_established(
        primary.tunnel_id
    )

    failed_entry = source.tunnel_storage.get(
        primary.tunnel_id
    )

    if failed_entry is not None:

        assert failed_entry.state in {
            TunnelState.DEGRADED,
            TunnelState.CLOSING,
            TunnelState.DEAD,
        }

    assert source.is_tunnel_e2e_established(
        reserve.tunnel_id
    )

    assert receiver.storage.active_count == 0

    assert not list(
        receiver.storage.partial_dir.glob(
            "*.part"
        )
    )

    transfer = receiver.storage.get(
        source.identity.node_id,
        result.transfer_id,
    )

    assert transfer is not None

    assert transfer.received_bytes == len(data)

    assert transfer.all_chunks_received

    recovery_ms = (
        recovery_at - fault_at
    ) * 1000

    print(
        "\nSPRINT7 FILE FAILOVER"
        f"\nFailed relay index: {victim_index}"
        f"\nFailed relay: {victim.identity.node_id.hex()}"
        f"\nPrimary tunnel: {primary.tunnel_id.hex()}"
        f"\nReserve tunnel: {reserve.tunnel_id.hex()}"
        f"\nTransferID: {result.transfer_id.hex()}"
        f"\nFile size: {result.file_size}"
        f"\nChunks: {result.chunk_count}"
        f"\nAcknowledged: {result.acknowledged_chunks}"
        f"\nRetries: {result.retries}"
        f"\nDuplicate chunks: {transfer.duplicate_chunks}"
        f"\nDuration ms: {result.duration_ms:.3f}"
        f"\nFault-to-reserve-send ms: {recovery_ms:.3f}"
        f"\nGoodput Mbps: {result.goodput_mbps:.6f}"
        f"\nSHA-256: {result.sha256.hex()}"
        "\nIntegrity: OK"
        "\nFailover: PASSED"
    )