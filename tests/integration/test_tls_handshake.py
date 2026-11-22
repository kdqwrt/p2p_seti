
import asyncio
import ssl

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization

from p2p.identity.identity import (
    calculate_node_id,
    load_or_create_identity,
)
from p2p.identity.tls_identity import create_tls_certificate
from p2p.identity.tls_context import (
    create_client_ssl_context,
    create_server_ssl_context,
)


from p2p.identity.tls_peer import (
    TLSPeerError,
    verify_tls_peer,
)

def peer_node_id(writer: asyncio.StreamWriter) -> bytes:
    """Получает NodeID из сертификата TLS-партнёра."""
    ssl_object = writer.get_extra_info("ssl_object")
    assert ssl_object is not None
    assert ssl_object.version() == "TLSv1.3"

    certificate_der = ssl_object.getpeercert(binary_form=True)
    assert certificate_der is not None

    certificate = x509.load_der_x509_certificate(
        certificate_der
    )

    public_key = certificate.public_key()
    public_bytes = public_key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )

    return calculate_node_id(public_bytes)


@pytest.mark.asyncio
async def test_mutual_tls_handshake(tmp_path):
    """Два узла устанавливают TLS 1.3 и проверяют NodeID."""

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1, key1 = create_tls_certificate(identity1, state1)
    cert2, key2 = create_tls_certificate(identity2, state2)

    server_context = create_server_ssl_context(
        cert2, key2, [cert1]
    )
    client_context = create_client_ssl_context(
        cert1, key1, [cert2]
    )

    received = []

    async def handle_client(reader, writer):
        try:
            # Сервер проверяет идентичность клиента.
            assert peer_node_id(writer) == identity1.node_id

            data = await reader.readexactly(4)
            received.append(data)

            writer.write(b"PONG")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle_client,
        "127.0.0.1",
        0,
        ssl=server_context,
    )

    try:
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
            ssl=client_context,
        )

        try:
            # Клиент проверяет идентичность сервера.
            assert peer_node_id(writer) == identity2.node_id

            # Обмен происходит внутри TLS.
            writer.write(b"PING")
            await writer.drain()

            response = await reader.readexactly(4)

            assert response == b"PONG"
            assert received == [b"PING"]

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_tls_rejects_wrong_node_id(tmp_path):
    """Доверенный TLS-узел отклоняется при несовпадении NodeID."""

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"
    state3 = tmp_path / "node3"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)
    identity3 = load_or_create_identity(state3)

    cert1, key1 = create_tls_certificate(identity1, state1)
    cert2, key2 = create_tls_certificate(identity2, state2)

    server_context = create_server_ssl_context(
        cert2, key2, [cert1]
    )

    client_context = create_client_ssl_context(
        cert1, key1, [cert2]
    )

    async def handle_client(reader, writer):
        try:
            await reader.read()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle_client,
        "127.0.0.1",
        0,
        ssl=server_context,
    )

    try:
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
            ssl=client_context,
        )

        try:
            # Соединение установлено с N2.
            assert verify_tls_peer(
                writer,
                identity2.node_id,
            ) == identity2.node_id

            # Но если ожидался N3, проверка должна отказать.
            with pytest.raises(
                TLSPeerError,
                match="does not match",
            ):
                verify_tls_peer(
                    writer,
                    identity3.node_id,
                )

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()



@pytest.mark.asyncio
async def test_tls_rejects_untrusted_server(tmp_path):
    """TLS отклоняет сервер с недоверенным сертификатом."""

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"
    state3 = tmp_path / "node3"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)
    identity3 = load_or_create_identity(state3)

    cert1, key1 = create_tls_certificate(identity1, state1)
    cert2, _ = create_tls_certificate(identity2, state2)
    cert3, key3 = create_tls_certificate(identity3, state3)

    # N3 принимает сертификат N1.
    server_context = create_server_ssl_context(
        cert3,
        key3,
        [cert1],
    )

    # N1 доверяет только N2, но подключится к N3.
    client_context = create_client_ssl_context(
        cert1,
        key1,
        [cert2],
    )

    async def handle_client(reader, writer):
        try:
            await reader.read()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle_client,
        "127.0.0.1",
        0,
        ssl=server_context,
    )

    try:
        port = server.sockets[0].getsockname()[1]

        with pytest.raises(ssl.SSLError):
            reader, writer = await asyncio.open_connection(
                "127.0.0.1",
                port,
                ssl=client_context,
            )

    finally:
        server.close()
        await server.wait_closed()



@pytest.mark.asyncio
async def test_tls_rejects_untrusted_client(tmp_path):
    """Недоверенный клиент не допускается к RPC-обработчику."""

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"
    state3 = tmp_path / "node3"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)
    identity3 = load_or_create_identity(state3)

    cert1, key1 = create_tls_certificate(identity1, state1)
    cert2, _ = create_tls_certificate(identity2, state2)
    cert3, key3 = create_tls_certificate(identity3, state3)

    # N1 доверяет только N2.
    server_context = create_server_ssl_context(
        cert1, key1, [cert2]
    )

    # N3 доверяет N1, но N1 не доверяет N3.
    client_context = create_client_ssl_context(
        cert3, key3, [cert1]
    )

    handler_called = asyncio.Event()

    async def handle_client(reader, writer):
        handler_called.set()
        try:
            writer.write(b"ACCEPTED")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle_client,
        "127.0.0.1",
        0,
        ssl=server_context,
    )

    try:
        port = server.sockets[0].getsockname()[1]

        try:
            reader, writer = await asyncio.open_connection(
                "127.0.0.1",
                port,
                ssl=client_context,
            )
        except (ssl.SSLError, ConnectionError, OSError):
            pass
        else:
            try:
                # На некоторых платформах клиент узнаёт
                # об отказе только при чтении данных.
                try:
                    data = await asyncio.wait_for(
                        reader.read(1024),
                        timeout=2.0,
                    )
                    assert data != b"ACCEPTED"
                except (ssl.SSLError, ConnectionError, OSError):
                    pass
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except (ssl.SSLError, ConnectionError, OSError):
                    pass

        # Обработчик приложения не должен запускаться.
        assert not handler_called.is_set()

    finally:
        server.close()
        await server.wait_closed()



@pytest.mark.asyncio
async def test_tls_handshake_without_persistent_pem_key(tmp_path):
    """TLS 1.3 работает без постоянных копий PEM-ключей."""

    from p2p.identity.tls_context import (
        load_identity_into_ssl_context,
    )
    from p2p.identity.tls_peer import verify_tls_peer

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1, key1 = create_tls_certificate(identity1, state1)
    cert2, key2 = create_tls_certificate(identity2, state2)

    # Удаляем дополнительные копии ключей.
    key1.unlink()
    key2.unlink()

    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.minimum_version = ssl.TLSVersion.TLSv1_3
    server_context.maximum_version = ssl.TLSVersion.TLSv1_3
    server_context.verify_mode = ssl.CERT_REQUIRED
    server_context.load_verify_locations(cafile=str(cert1))
    load_identity_into_ssl_context(
        server_context, cert2, identity2
    )

    client_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    client_context.check_hostname = False
    client_context.minimum_version = ssl.TLSVersion.TLSv1_3
    client_context.maximum_version = ssl.TLSVersion.TLSv1_3
    client_context.verify_mode = ssl.CERT_REQUIRED
    client_context.load_verify_locations(cafile=str(cert2))
    load_identity_into_ssl_context(
        client_context, cert1, identity1
    )

    received = []

    async def handle_client(reader, writer):
        try:
            verify_tls_peer(writer, identity1.node_id)

            data = await reader.readexactly(4)
            received.append(data)

            writer.write(b"PONG")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle_client,
        "127.0.0.1",
        0,
        ssl=server_context,
    )

    try:
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
            ssl=client_context,
        )

        try:
            verify_tls_peer(writer, identity2.node_id)

            writer.write(b"PING")
            await writer.drain()

            assert await reader.readexactly(4) == b"PONG"
            assert received == [b"PING"]

            assert not key1.exists()
            assert not key2.exists()

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()



@pytest.mark.asyncio
async def test_tls_handshake_with_identity_contexts(tmp_path):
    """Два узла обмениваются данными через новые TLS-контексты."""

    from p2p.identity.tls_identity import ensure_tls_certificate
    from p2p.identity.tls_context import (
        create_client_identity_ssl_context,
        create_server_identity_ssl_context,
    )
    from p2p.identity.tls_peer import verify_tls_peer

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

    server_context = create_server_identity_ssl_context(
        identity2,
        cert2,
        [cert1],
    )

    client_context = create_client_identity_ssl_context(
        identity1,
        cert1,
        [cert2],
    )

    async def handle_client(reader, writer):
        try:
            verify_tls_peer(writer, identity1.node_id)

            data = await reader.readexactly(4)
            assert data == b"PING"

            writer.write(b"PONG")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        handle_client,
        "127.0.0.1",
        0,
        ssl=server_context,
    )

    try:
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
            ssl=client_context,
        )

        try:
            assert verify_tls_peer(
                writer,
                identity2.node_id,
            ) == identity2.node_id

            writer.write(b"PING")
            await writer.drain()

            response = await reader.readexactly(4)

            assert response == b"PONG"

            # Дополнительные постоянные ключи не появились.
            assert not (state1 / "tls" / "node.key").exists()
            assert not (state2 / "tls" / "node.key").exists()

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()
