
"""Запускаемый пример AKE поверх взаимного TLS 1.3.

Сервер:
  python -m scripts.demo_ake server

Клиент:
  python -m scripts.demo_ake client
"""

import argparse
import asyncio
from pathlib import Path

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


def setup_crypto(state, peer_cert, server_mode):
    state = Path(state)
    peer_cert = Path(peer_cert)

    # Не создаём новую идентичность незаметно:
    # демонстрация использует существующие ключи узлов.
    if not (state / "identity_ed25519.key").is_file():
        raise FileNotFoundError(
            f"Missing identity in {state}. Start the P2P node first."
        )

    if not peer_cert.is_file():
        raise FileNotFoundError(
            f"Missing trusted peer certificate: {peer_cert}"
        )

    identity = load_or_create_identity(state)
    own_cert = ensure_tls_certificate(identity, state)

    # Доверенный NodeID получаем из заранее
    # выбранного сертификата партнёра.
    from cryptography import x509
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (
        Ed25519PublicKey,
    )
    from p2p.identity.identity import calculate_node_id

    cert = x509.load_pem_x509_certificate(
        peer_cert.read_bytes()
    )

    key = cert.public_key()

    if not isinstance(key, Ed25519PublicKey):
        raise ValueError("Trusted certificate must use Ed25519")

    peer_pub = key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )

    expected_node_id = calculate_node_id(peer_pub)

    if server_mode:
        context = create_server_identity_ssl_context(
            identity, own_cert, [peer_cert]
        )
    else:
        context = create_client_identity_ssl_context(
            identity, own_cert, [peer_cert]
        )

    return identity, expected_node_id, context


async def run_server(args):
    identity, expected_peer, tls_context = setup_crypto(
        args.state,
        args.peer_cert,
        server_mode=True,
    )

    async def handle_client(reader, writer):
        try:
            verify_tls_peer(writer, expected_peer)

            session = await server_handshake(
                reader,
                writer,
                identity,
                expected_peer,
            )

            print("[OK] TLS 1.3 and AKE authenticated", flush=True)
            print(
                "[OK] Session fingerprint:",
                session.transcript.hex()[:16],
                flush=True,
            )

            message = await session.receive(reader)
            print(
                "[RECEIVED]",
                message.decode("utf-8"),
                flush=True,
            )

            await session.send(
                writer,
                "Сообщение принято защищённым каналом AKE".encode(
                    "utf-8"
                ),
            )

            print("[OK] Encrypted response sent", flush=True)

        except (
            AKEError,
            ValueError,
            ConnectionError,
            UnicodeDecodeError,
        ) as exc:
            print(
                "[REJECTED]",
                type(exc).__name__,
                str(exc),
                flush=True,
            )

        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, ConnectionError):
                pass

    server = await asyncio.start_server(
        handle_client,
        host=args.host,
        port=args.port,
        ssl=tls_context,
    )

    print("[SERVER] Listening:", args.host, args.port)
    print("[SERVER] Local NodeID:", identity.node_id.hex())
    print("[SERVER] Expected peer:", expected_peer.hex())

    async with server:
        await server.serve_forever()


async def run_client(args):
    identity, expected_peer, tls_context = setup_crypto(
        args.state,
        args.peer_cert,
        server_mode=False,
    )

    reader, writer = await asyncio.open_connection(
        args.host,
        args.port,
        ssl=tls_context,
    )

    try:
        verify_tls_peer(writer, expected_peer)

        session = await client_handshake(
            reader,
            writer,
            identity,
            expected_peer,
        )

        print("[OK] TLS 1.3 and AKE authenticated")
        print(
            "[OK] Session fingerprint:",
            session.transcript.hex()[:16],
        )

        await session.send(
            writer,
            args.message.encode("utf-8"),
        )

        print("[OK] Encrypted message sent")

        response = await session.receive(reader)
        print("[RESPONSE]", response.decode("utf-8"))

    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (OSError, ConnectionError):
            pass


def main():
    parser = argparse.ArgumentParser(
        description="P2P authenticated key exchange demonstration"
    )

    parser.add_argument(
        "role",
        choices=["server", "client"],
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9202)

    parser.add_argument("--state")
    parser.add_argument("--peer-cert")

    parser.add_argument(
        "--message",
        default="Привет от Node1 через собственный AKE!",
    )

    args = parser.parse_args()

    if args.state is None:
        args.state = (
            "state/node2"
            if args.role == "server"
            else "state/node1"
        )

    if args.peer_cert is None:
        args.peer_cert = (
            "state/node1/tls/node.crt"
            if args.role == "server"
            else "state/node2/tls/node.crt"
        )

    try:
        if args.role == "server":
            asyncio.run(run_server(args))
        else:
            asyncio.run(run_client(args))
    except KeyboardInterrupt:
        print("\n[STOPPED]")
    except (AKEError, OSError, ValueError) as exc:
        print("[ERROR]", type(exc).__name__, str(exc))
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
