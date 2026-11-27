import asyncio
import socket

import pytest

from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    load_or_create_identity,
)
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.protocol.codec import encode_frame
from p2p.protocol.constants import MessageType, PROTOCOL_VERSION
from p2p.protocol.contact import Contact
from p2p.protocol.frame import Frame
from p2p.protocol.messages import encode_ping
from p2p.transport.connection import send_request
from p2p.transport.server import TCPServer
from p2p.transport.stream_decoder import StreamDecoder


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def setup_identities(tmp_path):
    server_identity = load_or_create_identity(
        tmp_path / "server"
    )
    client_identity = load_or_create_identity(
        tmp_path / "client"
    )

    server_cert = ensure_tls_certificate(
        server_identity,
        tmp_path / "server",
    )
    client_cert = ensure_tls_certificate(
        client_identity,
        tmp_path / "client",
    )

    server_ctx = create_server_identity_ssl_context(
        server_identity,
        server_cert,
        [client_cert],
    )
    client_ctx = create_client_identity_ssl_context(
        client_identity,
        client_cert,
        [server_cert],
    )

    client_contact = Contact(
        node_id=client_identity.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=client_identity.public_key,
        host="127.0.0.1",
        port=65535,
    )

    return (
        server_identity,
        client_identity,
        server_ctx,
        client_ctx,
        client_contact,
    )


async def start_server(
    tmp_path,
    server_ctx,
    server_identity,
    client_identity,
    observed,
):
    port = free_port()

    server_contact = Contact(
        node_id=server_identity.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=server_identity.public_key,
        host="127.0.0.1",
        port=port,
    )

    server = TCPServer(
        host="127.0.0.1",
        port=port,
        local_contact=server_contact,
        read_timeout=5.0,
        protocol_version=PROTOCOL_VERSION,
        max_frame_payload=65536,
        on_ping=lambda contact: observed.append(contact.node_id),
        ssl_context=server_ctx,
        allowed_node_ids={client_identity.node_id},
        replay_db_path=tmp_path / "server" / "replay.sqlite3",
    )

    await server.start()
    return server, port


def make_ping(client_contact, request_id):
    return Frame(
        version=PROTOCOL_VERSION,
        message_type=MessageType.PING,
        flags=0,
        request_id=request_id,
        payload=encode_ping(
            sender=client_contact,
            timestamp_ms=123456789,
        ),
    )


async def receive_frame(reader, decoder):
    while True:
        data = await asyncio.wait_for(
            reader.read(4096),
            timeout=5,
        )

        assert data, "Connection closed before response"

        frames = decoder.feed_data(data)

        if frames:
            assert len(frames) == 1
            return frames[0]


@pytest.mark.asyncio
async def test_replay_rejected_in_same_tls_session(tmp_path):
    (
        server_identity,
        client_identity,
        server_ctx,
        client_ctx,
        client_contact,
    ) = setup_identities(tmp_path)

    observed = []

    server, port = await start_server(
        tmp_path,
        server_ctx,
        server_identity,
        client_identity,
        observed,
    )

    try:
        frame = make_ping(
            client_contact,
            b"A" * 16,
        )

        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
            ssl=client_ctx,
        )

        try:
            decoder = StreamDecoder()

            # Отправляем запрос впервые.
            writer.write(encode_frame(frame))
            await writer.drain()

            first = await receive_frame(reader, decoder)

            # Повторяем тот же запрос в той же сессии.
            writer.write(encode_frame(frame))
            await writer.drain()

            second = await receive_frame(reader, decoder)

            assert first.message_type == MessageType.PONG
            assert second.message_type == MessageType.ERROR

            # Обработчик вызван только один раз.
            assert observed == [client_identity.node_id]

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_replay_rejected_after_server_restart(tmp_path):
    (
        server_identity,
        client_identity,
        server_ctx,
        client_ctx,
        client_contact,
    ) = setup_identities(tmp_path)

    observed = []

    frame = make_ping(
        client_contact,
        b"B" * 16,
    )

    server, port = await start_server(
        tmp_path,
        server_ctx,
        server_identity,
        client_identity,
        observed,
    )

    try:
        first = await send_request(
            host="127.0.0.1",
            port=port,
            frame=frame,
            connect_timeout=3,
            response_timeout=5,
            protocol_version=PROTOCOL_VERSION,
            max_frame_payload=65536,
            ssl_context=client_ctx,
            expected_node_id=server_identity.node_id,
        )

        assert first.message_type == MessageType.PONG

    finally:
        await server.stop()

    # Новый сервер, новое TLS-соединение,
    # но та же сохранённая SQLite-база.
    server, port = await start_server(
        tmp_path,
        server_ctx,
        server_identity,
        client_identity,
        observed,
    )

    try:
        second = await send_request(
            host="127.0.0.1",
            port=port,
            frame=frame,
            connect_timeout=3,
            response_timeout=5,
            protocol_version=PROTOCOL_VERSION,
            max_frame_payload=65536,
            ssl_context=client_ctx,
            expected_node_id=server_identity.node_id,
        )

        assert second.message_type == MessageType.ERROR

        # После перезапуска повтор не вызвал обработчик.
        assert observed == [client_identity.node_id]

    finally:
        await server.stop()
