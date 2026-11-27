
import secrets
import time

import pytest

from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)
from p2p.protocol.contact import Contact
from p2p.protocol.constants import MessageType
from p2p.protocol.frame import Frame
from p2p.protocol.messages import (
    encode_ping,
    encode_find_node_request,
)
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


@pytest.mark.asyncio
async def test_tls_rejects_spoofed_ping_sender(tmp_path):
    """Узел не может отправить PING от имени другого NodeID."""

    attacker_dir = tmp_path / "attacker"
    victim_dir = tmp_path / "victim"
    server_dir = tmp_path / "server"

    attacker = load_or_create_identity(attacker_dir)
    victim = load_or_create_identity(victim_dir)
    server_identity = load_or_create_identity(server_dir)

    attacker_cert = ensure_tls_certificate(
        attacker, attacker_dir
    )
    server_cert = ensure_tls_certificate(
        server_identity, server_dir
    )

    client_ssl = create_client_identity_ssl_context(
        attacker,
        attacker_cert,
        [server_cert],
    )

    server_ssl = create_server_identity_ssl_context(
        server_identity,
        server_cert,
        [attacker_cert],
    )

    received = []

    server = TCPServer(
        host="127.0.0.1",
        port=0,
        local_contact=make_contact(server_identity, 9102),
        read_timeout=3.0,
        protocol_version=1,
        max_frame_payload=65536,
        ssl_context=server_ssl,
        allowed_node_ids={attacker.node_id},
        on_ping=lambda contact: received.append(contact.node_id),
        replay_db_path=tmp_path / "replay.sqlite3",
    )

    await server.start()

    try:
        port = server._server.sockets[0].getsockname()[1]


        request = Frame(
            version=1,
            message_type=MessageType.PING,
            flags=0,
            request_id=secrets.token_bytes(16),
            payload=encode_ping(
                sender=make_contact(victim, 9103),
                timestamp_ms=int(time.time() * 1000),
            ),
        )

        try:
            response = await send_request(
                host="127.0.0.1",
                port=port,
                frame=request,
                connect_timeout=3.0,
                response_timeout=3.0,
                protocol_version=1,
                max_frame_payload=65536,
                ssl_context=client_ssl,
                expected_node_id=server_identity.node_id,
            )
        except RpcError:

            pass
        else:
            assert response.message_type == MessageType.ERROR


        assert received == []

    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_tls_rejects_spoofed_find_node_sender(tmp_path):
    """FIND_NODE с чужим NodeID должен быть отклонён."""

    attacker_dir = tmp_path / "attacker"
    victim_dir = tmp_path / "victim"
    server_dir = tmp_path / "server"

    attacker = load_or_create_identity(attacker_dir)
    victim = load_or_create_identity(victim_dir)
    server_identity = load_or_create_identity(server_dir)

    attacker_cert = ensure_tls_certificate(
        attacker, attacker_dir
    )
    server_cert = ensure_tls_certificate(
        server_identity, server_dir
    )

    client_ssl = create_client_identity_ssl_context(
        attacker,
        attacker_cert,
        [server_cert],
    )

    server_ssl = create_server_identity_ssl_context(
        server_identity,
        server_cert,
        [attacker_cert],
    )

    find_node_calls = []

    def on_find_node(target_node_id):
        find_node_calls.append(target_node_id)
        return []

    server = TCPServer(
        host="127.0.0.1",
        port=0,
        local_contact=make_contact(server_identity, 9102),
        read_timeout=3.0,
        protocol_version=1,
        max_frame_payload=65536,
        ssl_context=server_ssl,
        allowed_node_ids={attacker.node_id},
        on_find_node=on_find_node,
        replay_db_path=tmp_path / "replay.sqlite3",
    )

    await server.start()

    try:
        port = server._server.sockets[0].getsockname()[1]

        # TLS-клиент — attacker,
        # а отправитель внутри FIND_NODE — victim.
        request = Frame(
            version=1,
            message_type=MessageType.FIND_NODE_REQUEST,
            flags=0,
            request_id=secrets.token_bytes(16),
            payload=encode_find_node_request(
                sender=make_contact(victim, 9103),
                target_node_id=server_identity.node_id,
            ),
        )

        try:
            response = await send_request(
                host="127.0.0.1",
                port=port,
                frame=request,
                connect_timeout=3.0,
                response_timeout=3.0,
                protocol_version=1,
                max_frame_payload=65536,
                ssl_context=client_ssl,
                expected_node_id=server_identity.node_id,
            )
        except RpcError:
            # Клиент может преобразовать ERROR
            # в исключение.
            pass
        else:
            assert response.message_type == MessageType.ERROR

        # Обработчик поиска не должен вызываться.
        assert find_node_calls == []

    finally:
        await server.stop()

