
import asyncio
import secrets
import ssl
import time

import pytest

from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)
from p2p.protocol.contact import Contact
from p2p.protocol.constants import MessageType, PROTOCOL_VERSION
from p2p.protocol.frame import Frame
from p2p.protocol.messages import encode_ping
from p2p.transport.connection import RpcError, send_request
from p2p.transport.server import TCPServer


def make_contact(identity, port):
    return Contact(
        node_id=identity.node_id,
        identity_algorithm="ed25519",
        identity_public_key=identity.public_key,
        host="127.0.0.1",
        port=port,
    )


def make_ping(contact):
    return Frame(
        version=PROTOCOL_VERSION,
        message_type=MessageType.PING,
        flags=0,
        request_id=secrets.token_bytes(16),
        payload=encode_ping(
            sender=contact,
            timestamp_ms=int(time.time() * 1000),
        ),
    )


@pytest.mark.asyncio
async def test_tls_server_accepts_authorized_client(tmp_path):
    """Разрешённый узел получает PONG через TLS."""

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

    received = []

    server = TCPServer(
        host="127.0.0.1",
        port=0,
        local_contact=make_contact(identity2, 9102),
        read_timeout=3.0,
        protocol_version=PROTOCOL_VERSION,
        max_frame_payload=65536,
        ssl_context=server_ssl,
        allowed_node_ids={identity1.node_id},
        replay_db_path=tmp_path / "replay.sqlite3",
        on_ping=lambda contact: received.append(contact.node_id),
    )

    await server.start()

    try:
        port = server._server.sockets[0].getsockname()[1]

        response = await send_request(
            host="127.0.0.1",
            port=port,
            frame=make_ping(make_contact(identity1, 9101)),
            connect_timeout=3.0,
            response_timeout=3.0,
            protocol_version=PROTOCOL_VERSION,
            max_frame_payload=65536,
            ssl_context=client_ssl,
            expected_node_id=identity2.node_id,
        )

        assert response.message_type == MessageType.PONG
        assert received == [identity1.node_id]

    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_tls_server_rejects_disallowed_client(tmp_path):
    """
    Сертификат клиента доверенный,
    но его NodeID не входит в разрешённый список.
    """

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"
    state3 = tmp_path / "node3"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)
    identity3 = load_or_create_identity(state3)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)
    cert3 = ensure_tls_certificate(identity3, state3)

    # Сервер доверяет сертификатам N1 и N3.
    server_ssl = create_server_identity_ssl_context(
        identity2, cert2, [cert1, cert3]
    )

    # N3 доверяет серверу N2.
    client_ssl = create_client_identity_ssl_context(
        identity3, cert3, [cert2]
    )

    received = []

    server = TCPServer(
        host="127.0.0.1",
        port=0,
        local_contact=make_contact(identity2, 9102),
        read_timeout=3.0,
        protocol_version=PROTOCOL_VERSION,
        max_frame_payload=65536,
        ssl_context=server_ssl,
        allowed_node_ids={identity1.node_id},
        replay_db_path=tmp_path / "replay.sqlite3",
        on_ping=lambda contact: received.append(contact.node_id),
    )

    await server.start()

    try:
        port = server._server.sockets[0].getsockname()[1]

        # TLS доверяет N3, но сервер не разрешает его NodeID.
        with pytest.raises(
            (RpcError, ConnectionError, ssl.SSLError, OSError)
        ):
            await send_request(
                host="127.0.0.1",
                port=port,
                frame=make_ping(make_contact(identity3, 9103)),
                connect_timeout=3.0,
                response_timeout=3.0,
                protocol_version=PROTOCOL_VERSION,
                max_frame_payload=65536,
                ssl_context=client_ssl,
                expected_node_id=identity2.node_id,
            )

        # Запрещённый клиент не должен попасть в RPC.
        assert received == []

    finally:
        await server.stop()
