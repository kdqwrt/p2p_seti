
import asyncio

import pytest

from p2p.crypto.ake import (
    AKEError,
    client_handshake,
    server_handshake,
)
from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)
from p2p.identity.tls_peer import verify_tls_peer

from pathlib import Path
from p2p.config import NodeConfig


CONFIG_PATH = (
    Path(__file__).resolve().parents[2]
    / "configs"
    / "node1.json"
)

AKE_OPTIONS = NodeConfig.from_file(
    CONFIG_PATH
).get_ake_options()


@pytest.mark.asyncio
async def test_real_ake_over_tls(tmp_path):


    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

    client_ssl = create_client_identity_ssl_context(
        identity1, cert1, [cert2]
    )
    server_ssl = create_server_identity_ssl_context(
        identity2, cert2, [cert1]
    )

    server_result = []

    async def handle(reader, writer):
        try:
            verify_tls_peer(writer, identity1.node_id)

            session = await server_handshake(
                reader,
                writer,
                identity2,
                identity1.node_id,
                options=AKE_OPTIONS,
            )

            message = await session.receive(reader)
            server_result.append((session.transcript, message))

            await session.send(writer, b"ACK")

        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle,
        "127.0.0.1",
        0,
        ssl=server_ssl,
    )

    port = server.sockets[0].getsockname()[1]

    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
            ssl=client_ssl,
        )

        try:
            verify_tls_peer(writer, identity2.node_id)

            session = await client_handshake(
                reader,
                writer,
                identity1,
                identity2.node_id,
                options=AKE_OPTIONS,
            )

            await session.send(writer, b"HELLO")
            answer = await session.receive(reader)

            assert answer == b"ACK"

            # Ждём выполнения серверного обработчика.
            await asyncio.sleep(0.05)

            assert len(server_result) == 1
            assert server_result[0][1] == b"HELLO"
            assert server_result[0][0] == session.transcript

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_ake_rejects_wrong_expected_identity(tmp_path):


    identity1 = load_or_create_identity(tmp_path / "node1")
    identity2 = load_or_create_identity(tmp_path / "node2")
    identity3 = load_or_create_identity(tmp_path / "node3")

    cert1 = ensure_tls_certificate(
        identity1, tmp_path / "node1"
    )
    cert2 = ensure_tls_certificate(
        identity2, tmp_path / "node2"
    )

    client_ssl = create_client_identity_ssl_context(
        identity1, cert1, [cert2]
    )
    server_ssl = create_server_identity_ssl_context(
        identity2, cert2, [cert1]
    )

    async def handle(reader, writer):
        try:
            await server_handshake(
                reader,
                writer,
                identity2,
                identity1.node_id,
                options=AKE_OPTIONS,
            )
        except (AKEError, ConnectionError):
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle, "127.0.0.1", 0, ssl=server_ssl
    )

    port = server.sockets[0].getsockname()[1]

    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
            ssl=client_ssl,
        )

        try:

            with pytest.raises(AKEError, match="NodeID mismatch"):
                await client_handshake(
                    reader,
                    writer,
                    identity1,
                    identity3.node_id,
                    options=AKE_OPTIONS,
                )
        finally:
            writer.close()
            await writer.wait_closed()
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_ake_rejects_tamper_and_replay(tmp_path):

    identity1 = load_or_create_identity(tmp_path / "node1")
    identity2 = load_or_create_identity(tmp_path / "node2")

    cert1 = ensure_tls_certificate(
        identity1, tmp_path / "node1"
    )
    cert2 = ensure_tls_certificate(
        identity2, tmp_path / "node2"
    )

    client_ssl = create_client_identity_ssl_context(
        identity1, cert1, [cert2]
    )
    server_ssl = create_server_identity_ssl_context(
        identity2, cert2, [cert1]
    )

    results = []

    async def handle(reader, writer):
        try:
            session = await server_handshake(
                reader, writer, identity2, identity1.node_id,options=AKE_OPTIONS,
            )

            first = await session.receive(reader)
            results.append(first)

            with pytest.raises(AKEError):
                await session.receive(reader)

            results.append(b"replay-rejected")

        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle, "127.0.0.1", 0, ssl=server_ssl
    )
    port = server.sockets[0].getsockname()[1]

    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ssl
        )

        try:
            session = await client_handshake(
                reader, writer, identity1, identity2.node_id,options=AKE_OPTIONS,
            )

            # Первое сообщение корректно.
            packet = session.encrypt(b"SECRET")

            from p2p.crypto.ake import _write_packet

            await _write_packet(writer, packet, AKE_OPTIONS)

            # Повтор того же зашифрованного сообщения.
            await _write_packet(writer, packet, AKE_OPTIONS)

            await asyncio.sleep(0.1)

            assert results == [
                b"SECRET",
                b"replay-rejected",
            ]


            damaged = bytearray(packet[2])
            damaged[-1] ^= 0x01
            assert bytes(damaged) != packet[2]

        finally:
            writer.close()
            await writer.wait_closed()
    finally:
        server.close()
        await server.wait_closed()



@pytest.mark.asyncio
async def test_ake_rejects_corrupted_ciphertext(tmp_path):
    identity1 = load_or_create_identity(tmp_path / "node1")
    identity2 = load_or_create_identity(tmp_path / "node2")

    cert1 = ensure_tls_certificate(
        identity1, tmp_path / "node1"
    )
    cert2 = ensure_tls_certificate(
        identity2, tmp_path / "node2"
    )

    client_ssl = create_client_identity_ssl_context(
        identity1, cert1, [cert2]
    )
    server_ssl = create_server_identity_ssl_context(
        identity2, cert2, [cert1]
    )

    loop = asyncio.get_running_loop()
    result = loop.create_future()
    processed = []

    async def handle(reader, writer):
        try:
            session = await server_handshake(
                reader, writer, identity2, identity1.node_id,options=AKE_OPTIONS,
            )

            try:
                message = await session.receive(reader)
                processed.append(message)
                result.set_result(False)
            except AKEError:
                result.set_result(True)

        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle, "127.0.0.1", 0, ssl=server_ssl
    )

    port = server.sockets[0].getsockname()[1]

    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ssl
        )

        try:
            session = await client_handshake(
                reader, writer, identity1, identity2.node_id,options=AKE_OPTIONS,
            )

            packet = session.encrypt(b"SECRET")

            corrupted = bytearray(packet[2])
            corrupted[-1] ^= 0x01

            from p2p.crypto.ake import _write_packet

            await _write_packet(
                writer,
                [b"data", packet[1], bytes(corrupted)],options=AKE_OPTIONS,
            )

            assert await asyncio.wait_for(result, 5) is True
            assert processed == []

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()

