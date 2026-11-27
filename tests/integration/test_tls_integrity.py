import asyncio
import secrets
import ssl
import socket

from contextlib import suppress

import pytest

from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    load_or_create_identity,
)
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)
from p2p.protocol.codec import encode_frame
from p2p.protocol.constants import MessageType, PROTOCOL_VERSION
from p2p.protocol.contact import Contact
from p2p.protocol.frame import Frame
from p2p.protocol.messages import (
    encode_ping,
    encode_find_node_request,
)
from p2p.transport.server import TCPServer


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class TLSRecordProxy:
    """
    Прокси между TLS-клиентом и TLS-сервером.

    Не расшифровывает данные.
    Пересылает TLS-записи и однократно изменяет
    последний байт выбранной записи.
    """

    def __init__(self, target_port, mode):
        self.target_port = target_port
        self.mode = mode

        self.server = None
        self.port = None

        self.arm_application = False
        self.modified = False

        self.tasks = set()

    async def start(self):
        self.server = await asyncio.start_server(
            self._accept,
            "127.0.0.1",
            0,
        )
        self.port = self.server.sockets[0].getsockname()[1]

    async def stop(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

        for task in list(self.tasks):
            task.cancel()

        if self.tasks:
            await asyncio.gather(
                *self.tasks,
                return_exceptions=True,
            )

    async def _accept(self, client_reader, client_writer):
        server_writer = None

        try:
            server_reader, server_writer = (
                await asyncio.open_connection(
                    "127.0.0.1",
                    self.target_port,
                )
            )

            to_server = asyncio.create_task(
                self._relay(
                    client_reader,
                    server_writer,
                    direction="client",
                )
            )

            to_client = asyncio.create_task(
                self._relay(
                    server_reader,
                    client_writer,
                    direction="server",
                )
            )

            self.tasks.update({to_server, to_client})

            done, pending = await asyncio.wait(
                {to_server, to_client},
                return_when=asyncio.FIRST_COMPLETED,
            )

            for task in pending:
                task.cancel()

            await asyncio.gather(
                *pending,
                return_exceptions=True,
            )

            await asyncio.gather(
                *done,
                return_exceptions=True,
            )

        finally:
            client_writer.close()

            if server_writer is not None:
                server_writer.close()

            with suppress(Exception):
                await client_writer.wait_closed()

            if server_writer is not None:
                with suppress(Exception):
                    await server_writer.wait_closed()

    async def _relay(self, reader, writer, direction):
        try:
            while True:
                # TLS record header: 5 байт.
                header = await reader.readexactly(5)

                # Тело записи имеет длину из последних двух
                # байтов TLS record header.
                length = int.from_bytes(header[3:5], "big")

                if length > 18432:
                    return

                body = await reader.readexactly(length)

                # В TLS 1.3 тип 23 — зашифрованная запись.
                encrypted_record = header[0] == 23

                should_modify = False

                if not self.modified and encrypted_record:
                    if (
                        self.mode == "application"
                        and direction == "client"
                        and self.arm_application
                    ):
                        should_modify = True

                    elif (
                        self.mode == "handshake"
                        and direction == "server"
                    ):
                        should_modify = True

                if should_modify and len(body) > 0:
                    corrupted = bytearray(body)

                    # Меняем байт внутри защищённой записи,
                    # не меняя её длину.
                    corrupted[-1] ^= 0x01

                    body = bytes(corrupted)
                    self.modified = True

                writer.write(header + body)
                await writer.drain()

        except (
            asyncio.IncompleteReadError,
            ConnectionError,
            OSError,
        ):
            return


def make_contact(identity, port):
    return Contact(
        node_id=identity.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=identity.public_key,
        host="127.0.0.1",
        port=port,
    )


async def prepare_environment(tmp_path):
    server_dir = tmp_path / "server"
    client_dir = tmp_path / "client"

    server_identity = load_or_create_identity(server_dir)
    client_identity = load_or_create_identity(client_dir)

    server_cert = ensure_tls_certificate(
        server_identity,
        server_dir,
    )

    client_cert = ensure_tls_certificate(
        client_identity,
        client_dir,
    )

    server_ssl = create_server_identity_ssl_context(
        server_identity,
        server_cert,
        [client_cert],
    )

    client_ssl = create_client_identity_ssl_context(
        client_identity,
        client_cert,
        [server_cert],
    )

    calls = []

    def on_ping(contact):
        calls.append("PING")

    def on_find_node(target):
        calls.append("FIND_NODE")
        return []

    server = TCPServer(
        host="127.0.0.1",
        port=free_port(),
        local_contact=make_contact(server_identity, 9102),
        read_timeout=3.0,
        protocol_version=PROTOCOL_VERSION,
        max_frame_payload=65536,
        on_ping=on_ping,
        on_find_node=on_find_node,
        ssl_context=server_ssl,
        allowed_node_ids={client_identity.node_id},
        replay_db_path=tmp_path / "replay.sqlite3",
    )

    await server.start()

    return server, client_ssl, client_identity, calls


def make_request(identity, kind):
    sender = make_contact(identity, 65535)

    if kind == "PING":
        message_type = MessageType.PING
        payload = encode_ping(
            sender=sender,
            timestamp_ms=123456789,
        )

    elif kind == "FIND_NODE":
        message_type = MessageType.FIND_NODE_REQUEST
        payload = encode_find_node_request(
            sender=sender,
            target_node_id=secrets.token_bytes(32),
        )

    else:
        raise ValueError("Unsupported test request")

    return Frame(
        version=PROTOCOL_VERSION,
        message_type=message_type,
        flags=0,
        request_id=secrets.token_bytes(16),
        payload=payload,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["PING", "FIND_NODE"])
async def test_corrupted_tls_application_record(tmp_path, kind):
    """
    Порча TLS ciphertext не приводит
    к обработке прикладного запроса.
    """

    server, client_ssl, identity, calls = (
        await prepare_environment(tmp_path)
    )

    proxy = TLSRecordProxy(
        target_port=server.port,
        mode="application",
    )

    await proxy.start()

    writer = None

    try:
        # Сначала успешно завершаем TLS handshake.
        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            proxy.port,
            ssl=client_ssl,
        )

        assert writer.get_extra_info("ssl_object").version() == (
            "TLSv1.3"
        )

        # После handshake разрешаем прокси испортить
        # первую зашифрованную запись клиента.
        proxy.arm_application = True

        frame = make_request(identity, kind)

        writer.write(encode_frame(frame))
        await writer.drain()

        # Сервер должен прервать обмен или вернуть EOF.
        # Корректного прикладного ответа быть не должно.
        try:
            data = await asyncio.wait_for(
                reader.read(4096),
                timeout=3.0,
            )
            assert data == b"", (
                "Corrupted TLS record produced readable data"
            )

        except (ssl.SSLError, ConnectionError, OSError):
            pass

        # Действительно был повреждён зашифрованный record.
        assert proxy.modified

        # Важнейшая проверка: обработчик не вызван.
        assert calls == []

    finally:
        if writer is not None:
            writer.close()
            with suppress(Exception):
                await writer.wait_closed()

        await proxy.stop()
        await server.stop()


@pytest.mark.asyncio
async def test_corrupted_tls_handshake(tmp_path):
    """
    Повреждение зашифрованной части TLS handshake
    не должно позволять установить соединение.
    """

    server, client_ssl, identity, calls = (
        await prepare_environment(tmp_path)
    )

    proxy = TLSRecordProxy(
        target_port=server.port,
        mode="handshake",
    )

    await proxy.start()

    writer = None

    try:
        # Прокси испортит первую зашифрованную запись
        # от сервера во время TLS handshake.
        with pytest.raises(
            (ssl.SSLError, ConnectionError, OSError)
        ):
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(
                    "127.0.0.1",
                    proxy.port,
                    ssl=client_ssl,
                ),
                timeout=5.0,
            )

        assert proxy.modified
        assert calls == []

    finally:
        if writer is not None:
            writer.close()
            with suppress(Exception):
                await writer.wait_closed()

        await proxy.stop()
        await server.stop()
