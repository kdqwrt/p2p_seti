
import asyncio

import pytest

from p2p.crypto.ake import (
    AKEOptions,
    client_handshake,
    server_handshake,
)
from p2p.identity.identity import load_or_create_identity


OPTIONS = AKEOptions(
    max_packet=65536,
    max_message=60000,
    handshake_timeout_ms=5000,
)


@pytest.mark.asyncio
async def test_ake_direct_tcp_unknown_peer(tmp_path):
    identity1 = load_or_create_identity(
        tmp_path / "node1"
    )
    identity2 = load_or_create_identity(
        tmp_path / "node2"
    )

    result = asyncio.get_running_loop().create_future()

    async def handle(reader, writer):
        session = None

        try:
            session = await server_handshake(
                reader,
                writer,
                identity2,
                expected_peer_node_id=None,
                options=OPTIONS,
            )

            message = await session.receive(reader)

            await session.send(writer, b"ACK")

            result.set_result((
                session.peer_node_id,
                session.session_id,
                session.transcript,
                message,
            ))

        except Exception as exc:
            if not result.done():
                result.set_exception(exc)

        finally:
            if session is not None:
                session.close()

            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle,
        "127.0.0.1",
        0,
    )

    port = server.sockets[0].getsockname()[1]

    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
        )

        session = None

        try:
            # TLS не используется.
            assert writer.get_extra_info("ssl_object") is None

            session = await client_handshake(
                reader,
                writer,
                identity1,
                expected_peer_node_id=identity2.node_id,
                options=OPTIONS,
            )

            assert session.peer_node_id == identity2.node_id

            await session.send(
                writer,
                b"SECRET_MESSAGE",
            )

            response = await session.receive(reader)

            assert response == b"ACK"

            server_result = await asyncio.wait_for(
                result,
                timeout=5,
            )

            assert server_result == (
                identity1.node_id,
                session.session_id,
                session.transcript,
                b"SECRET_MESSAGE",
            )

        finally:
            if session is not None:
                session.close()

            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()
