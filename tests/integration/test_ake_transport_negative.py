
import asyncio
import logging
import secrets
import socket

import pytest
import pytest_asyncio

from p2p.crypto.ake import (
    AKEOptions,
    client_handshake,
    _write_packet,
)

from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    load_or_create_identity,
)

from p2p.protocol.codec import encode_frame
from p2p.protocol.constants import (
    MessageType,
    PROTOCOL_VERSION,
)
from p2p.protocol.contact import Contact
from p2p.protocol.frame import Frame
from p2p.protocol.messages import (
    encode_ping,
    decode_error,
)

from p2p.transport.connection import (
    RpcError,
    send_request,
)
from p2p.transport.server import TCPServer


OPTIONS = AKEOptions(
    max_packet=65536,
    max_message=60000,
    handshake_timeout_ms=5000,
)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def make_contact(identity, port):
    return Contact(
        node_id=identity.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=identity.public_key,
        host="127.0.0.1",
        port=port,
    )


def make_ping(contact, request_id=None):
    if request_id is None:
        request_id = secrets.token_bytes(16)

    return Frame(
        version=PROTOCOL_VERSION,
        message_type=MessageType.PING,
        flags=0,
        request_id=request_id,
        payload=encode_ping(
            sender=contact,
            timestamp_ms=123456789,
        ),
    )


async def start_server(
    tmp_path,
    identity,
    observed,
    secure=True,
):
    port = free_port()

    server = TCPServer(
        host="127.0.0.1",
        port=port,
        local_contact=make_contact(identity, port),
        read_timeout=5.0,
        protocol_version=PROTOCOL_VERSION,
        max_frame_payload=65536,
        on_ping=lambda contact: observed.append(
            contact.node_id
        ),
        ake_identity=identity if secure else None,
        ake_options=OPTIONS if secure else None,
        replay_db_path=(
            tmp_path / "replay.sqlite3"
            if secure else None
        ),
    )

    await server.start()

    return server, port


async def raw_rpc(
    client_identity,
    server_identity,
    port,
    frame,
):
    return await send_request(
        host="127.0.0.1",
        port=port,
        frame=frame,
        connect_timeout=3,
        response_timeout=5,
        protocol_version=PROTOCOL_VERSION,
        max_frame_payload=65536,
        expected_node_id=server_identity.node_id,
        ake_identity=client_identity,
        ake_options=OPTIONS,
    )


async def open_ake(
    client_identity,
    server_identity,
    port,
):
    reader, writer = await asyncio.open_connection(
        "127.0.0.1",
        port,
    )

    try:
        session = await client_handshake(
            reader,
            writer,
            client_identity,
            expected_peer_node_id=server_identity.node_id,
            options=OPTIONS,
        )

        return reader, writer, session

    except BaseException:
        writer.close()
        await writer.wait_closed()
        raise


async def close_ake(writer, session):
    session.close()
    writer.close()

    try:
        await writer.wait_closed()
    except (OSError, ConnectionError):
        pass


async def assert_connection_closed(reader):
    try:
        data = await asyncio.wait_for(
            reader.read(1),
            timeout=7,
        )

        assert data == b""

    except ConnectionResetError:
        pass


@pytest_asyncio.fixture
async def ake_environment(tmp_path):
    client = load_or_create_identity(
        tmp_path / "client"
    )

    server_identity = load_or_create_identity(
        tmp_path / "server"
    )

    contact = make_contact(client, 65535)
    observed = []

    server, port = await start_server(
        tmp_path,
        server_identity,
        observed,
    )

    try:
        yield (
            client,
            server_identity,
            contact,
            observed,
            port,
        )

    finally:
        await server.stop()


# 1. Повтор RPC между независимыми AKE-сессиями.

@pytest.mark.asyncio
async def test_ake_cross_session_rpc_replay(
    ake_environment,
):
    client, peer, contact, observed, port = (
        ake_environment
    )

    frame = make_ping(contact)

    first = await raw_rpc(
        client, peer, port, frame
    )

    assert first.message_type == MessageType.PONG
    assert observed == [client.node_id]

    # Новый handshake и новые ключи,
    # но тот же идентификатор RPC.
    second = await raw_rpc(
        client, peer, port, frame
    )

    assert second.message_type == MessageType.ERROR

    error = decode_error(second.payload)

    assert error["code"] == "REPLAY_DETECTED"

    # Повторный прикладной вызов не состоялся.
    assert observed == [client.node_id]


# 2. Защита от повтора после перезапуска сервера.

@pytest.mark.asyncio
async def test_ake_replay_after_server_restart(
    tmp_path,
):
    client = load_or_create_identity(
        tmp_path / "client"
    )

    peer = load_or_create_identity(
        tmp_path / "server"
    )

    contact = make_contact(client, 65535)
    frame = make_ping(contact)

    observed = []

    server, port = await start_server(
        tmp_path,
        peer,
        observed,
    )

    try:
        response = await raw_rpc(
            client, peer, port, frame
        )

        assert response.message_type == MessageType.PONG
        assert observed == [client.node_id]

    finally:
        await server.stop()

    # Новый экземпляр сервера,
    # но прежняя SQLite-база ReplayGuard.
    server, port = await start_server(
        tmp_path,
        peer,
        observed,
    )

    try:
        response = await raw_rpc(
            client, peer, port, frame
        )

        assert response.message_type == MessageType.ERROR

        error = decode_error(response.payload)

        assert error["code"] == "REPLAY_DETECTED"

        assert observed == [client.node_id]

    finally:
        await server.stop()


# 3. Старый шифротекст в новой AKE-сессии.

@pytest.mark.asyncio
async def test_ake_old_ciphertext_in_new_session(
    ake_environment,
    caplog,
):
    client, peer, contact, observed, port = (
        ake_environment
    )

    frame = make_ping(contact)

    reader1, writer1, session1 = await open_ake(
        client, peer, port
    )

    try:
        old_session_id = session1.session_id

        packet = session1.encrypt(
            encode_frame(frame)
        )

        await _write_packet(
            writer1,
            packet,
            OPTIONS,
        )

        response = await asyncio.wait_for(
            session1.receive(reader1),
            timeout=5,
        )

        assert response
        assert observed == [client.node_id]

    finally:
        await close_ake(writer1, session1)

    reader2, writer2, session2 = await open_ake(
        client, peer, port
    )

    try:
        assert session2.session_id != old_session_id

        # Счётчик нового соединения равен нулю,
        # но криптографические ключи уже другие.
        assert session2.send_counter == 0
        assert packet[1] == 0

        with caplog.at_level(logging.WARNING):
            await _write_packet(
                writer2,
                packet,
                OPTIONS,
            )

            await assert_connection_closed(reader2)

        assert "event=ake_error" in caplog.text
        assert "Message authentication failed" in caplog.text

        assert observed == [client.node_id]

    finally:
        await close_ake(writer2, session2)


# 4. Повреждение шифротекста на реальном TCPServer.

@pytest.mark.asyncio
async def test_ake_transport_rejects_tampered_packet(
    ake_environment,
    caplog,
):
    client, peer, contact, observed, port = (
        ake_environment
    )

    reader, writer, session = await open_ake(
        client, peer, port
    )

    try:
        frame = make_ping(contact)

        packet = session.encrypt(
            encode_frame(frame)
        )

        ciphertext = bytearray(packet[2])

        ciphertext[-1] ^= 0x01

        packet[2] = bytes(ciphertext)

        with caplog.at_level(logging.WARNING):
            await _write_packet(
                writer,
                packet,
                OPTIONS,
            )

            await assert_connection_closed(reader)

        assert "event=ake_error" in caplog.text
        assert "Message authentication failed" in caplog.text

        # Повреждённый запрос не дошёл до Dispatcher.
        assert observed == []

    finally:
        await close_ake(writer, session)


# 5. Повтор зашифрованного пакета внутри сессии.

@pytest.mark.asyncio
async def test_ake_transport_rejects_packet_replay(
    ake_environment,
    caplog,
):
    client, peer, contact, observed, port = (
        ake_environment
    )

    reader, writer, session = await open_ake(
        client, peer, port
    )

    try:
        frame = make_ping(contact)

        packet = session.encrypt(
            encode_frame(frame)
        )

        await _write_packet(
            writer,
            packet,
            OPTIONS,
        )

        response = await asyncio.wait_for(
            session.receive(reader),
            timeout=5,
        )

        assert response
        assert observed == [client.node_id]

        # Повторяем тот же пакет с тем же счётчиком.
        with caplog.at_level(logging.WARNING):
            await _write_packet(
                writer,
                packet,
                OPTIONS,
            )

            await assert_connection_closed(reader)

        assert "event=ake_error" in caplog.text
        assert "Replay or out-of-order message" in caplog.text

        assert observed == [client.node_id]

    finally:
        await close_ake(writer, session)


# 6. Подмена отправителя внутри RPC.

@pytest.mark.asyncio
async def test_ake_rejects_spoofed_rpc_sender(
    ake_environment,
    tmp_path,
):
    client, peer, _, observed, port = (
        ake_environment
    )

    impostor = load_or_create_identity(
        tmp_path / "impostor"
    )

    fake_contact = make_contact(
        impostor,
        65534,
    )

    frame = make_ping(fake_contact)

    # Сессия принадлежит client,
    # но в PING указан другой NodeID.
    response = await raw_rpc(
        client, peer, port, frame
    )

    assert response.message_type == MessageType.ERROR

    error = decode_error(response.payload)

    assert error["code"] == "INVALID_PAYLOAD"

    assert observed == []


# 7. Незашифрованный RPC на защищённом сервере.

@pytest.mark.asyncio
async def test_ake_rejects_plaintext_rpc(
    ake_environment,
    caplog,
):
    client, peer, contact, observed, port = (
        ake_environment
    )

    reader, writer = await asyncio.open_connection(
        "127.0.0.1",
        port,
    )

    try:
        frame = make_ping(contact)

        # Отправляем обычный Frame без AKE.
        with caplog.at_level(logging.WARNING):
            writer.write(encode_frame(frame))
            await writer.drain()

            await assert_connection_closed(reader)

        assert "event=ake_error" in caplog.text

        assert observed == []

    finally:
        writer.close()

        try:
            await writer.wait_closed()
        except (OSError, ConnectionError):
            pass

    # После отклонения сервер продолжает работать.
    response = await raw_rpc(
        client,
        peer,
        port,
        make_ping(contact),
    )

    assert response.message_type == MessageType.PONG
    assert observed == [client.node_id]


# 8. Запрет автоматического перехода на обычный TCP.

@pytest.mark.asyncio
async def test_ake_does_not_fallback_to_plain_tcp(
    tmp_path,
    caplog,
):
    client = load_or_create_identity(
        tmp_path / "client"
    )

    peer = load_or_create_identity(
        tmp_path / "server"
    )

    contact = make_contact(client, 65535)
    observed = []

    # Сервер намеренно работает без AKE и TLS.
    server, port = await start_server(
        tmp_path,
        peer,
        observed,
        secure=False,
    )

    try:
        # Контрольная проверка:
        # обычный TCP действительно работает.
        response = await send_request(
            host="127.0.0.1",
            port=port,
            frame=make_ping(contact),
            connect_timeout=3,
            response_timeout=5,
            protocol_version=PROTOCOL_VERSION,
            max_frame_payload=65536,
        )

        assert response.message_type == MessageType.PONG
        assert observed == [client.node_id]

        observed.clear()
        caplog.clear()

        # Защищённый клиент не должен переходить
        # на незашифрованное соединение.
        with caplog.at_level(logging.INFO):
            with pytest.raises(
                RpcError,
                match="AKE connection failed",
            ):
                await raw_rpc(
                    client,
                    peer,
                    port,
                    make_ping(contact),
                )

        assert "event=ake_error" in caplog.text
        assert "event=frame_sent" not in caplog.text
        assert observed == []

    finally:
        await server.stop()
