import asyncio
import secrets

import pytest

from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
)

from p2p.crypto.ake import (
    AKEError,
    DOMAIN,
    _public_x25519,
    _read_packet,
    _write_packet,
    _transcript,
    client_handshake,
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
@pytest.mark.parametrize(
    "attack",
    ["corrupted_signature", "substituted_ephemeral_key"],
)
async def test_ake_rejects_handshake_tampering(tmp_path, attack):
    """
    Аутентифицированный TLS-сервер отправляет
    повреждённое сообщение AKE.

    Клиент обязан отклонить handshake до отправки
    прикладных данных.
    """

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

    application_calls = []
    server_errors = []

    async def malicious_server(reader, writer):
        try:
            verify_tls_peer(writer, identity1.node_id)

            hello = await _read_packet(reader, AKE_OPTIONS)

            assert len(hello) == 6
            assert hello[0] == b"hello"
            assert hello[1] == 2

            (
                _,
                version,
                client_pub,
                client_eph,
                client_nonce,
                session_id,
            ) = hello

            assert len(session_id) == 32

            ephemeral = X25519PrivateKey.generate()
            server_eph = _public_x25519(ephemeral)
            server_nonce = secrets.token_bytes(32)

            transcript = _transcript(
                client_pub,
                identity2.public_key,
                client_eph,
                server_eph,
                client_nonce,
                server_nonce,
                session_id,
            )

            signature = identity2.sign(
                DOMAIN + b"/server-sign/" + transcript
            )

            if attack == "corrupted_signature":
                signature = (
                    bytes([signature[0] ^ 0x01])
                    + signature[1:]
                )

            elif attack == "substituted_ephemeral_key":
                # Подпись создана для одного ключа,
                # но в ответ подставляется другой.
                substituted = X25519PrivateKey.generate()
                server_eph = _public_x25519(substituted)

            await _write_packet(
                writer,
                [
                    b"response",
                    identity2.public_key,
                    server_eph,
                    server_nonce,
                    signature,
                ],
                AKE_OPTIONS,
            )

            # Никаких прикладных операций здесь нет:
            # сервер имитирует атакующего участника.

        except Exception as exc:
            server_errors.append(exc)

        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, ConnectionError):
                pass

    server = await asyncio.start_server(
        malicious_server,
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

            # Обе атаки должны приводить к ошибке подписи.
            with pytest.raises(
                AKEError,
                match="Invalid AKE signature",
            ):
                await client_handshake(
                    reader,
                    writer,
                    identity1,
                    identity2.node_id,
                    options=AKE_OPTIONS,
                )

            assert application_calls == []

        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, ConnectionError):
                pass

    finally:
        server.close()
        await server.wait_closed()

    assert server_errors == []
