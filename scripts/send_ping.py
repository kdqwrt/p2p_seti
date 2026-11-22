import argparse
import asyncio
import secrets
import time


from p2p.protocol.constants import (
    PROTOCOL_VERSION,
    MessageType,
)
from p2p.protocol.contact import Contact
from p2p.protocol.frame import Frame
from p2p.protocol.messages import (
    decode_error,
    decode_pong,
    encode_ping,
)
from p2p.transport.connection import send_request
from pathlib import Path
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
)
from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    load_or_create_identity,
)
from p2p.protocol.contact import validate_contact

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Send a test PING request to a P2P node."
    )

    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Target node host",
    )

    parser.add_argument(
        "--port",
        type=int,
        required=True,
        help="Target node port",
    )

    parser.add_argument(
        "--state-dir",
        default="state/ping-client",
        help="Directory for persistent Ed25519 client identity",
    )


    parser.add_argument(
        "--transport",
        choices=["tcp", "tls"],
        default="tcp",
        help="Transport protocol",
    )

    parser.add_argument(
        "--client-cert",
        help="TLS certificate belonging to the client identity",
    )

    parser.add_argument(
        "--peer-cert",
        help="Trusted TLS certificate of the target node",
    )

    parser.add_argument(
        "--expected-node-id",
        help="Expected remote NodeID as 64 hexadecimal characters",
    )


    return parser.parse_args()


async def main() -> None:
    args = parse_args()

    request_id = secrets.token_bytes(16)
    timestamp_ms = int(time.time() * 1000)


    # Загружаем или создаём постоянную Ed25519 identity.
    identity = load_or_create_identity(
        Path(args.state_dir)
    )

    sender = Contact(
        node_id=identity.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=identity.public_key,
        host="127.0.0.1",
        port=65535,
    )

    validate_contact(sender)

    print(
        f"Sender NodeID: {identity.node_id.hex()}"
    )


    payload = encode_ping(
        sender=sender,
        timestamp_ms=timestamp_ms,
    )

    frame = Frame(
        version=PROTOCOL_VERSION,
        message_type=MessageType.PING,
        flags=0,
        request_id=request_id,
        payload=payload,
    )

    print(
        f"Sending PING request_id={request_id.hex()}"
    )


    ssl_context = None
    expected_node_id = None

    if args.expected_node_id:
        try:
            expected_node_id = bytes.fromhex(
                args.expected_node_id
            )
        except ValueError as exc:
            raise ValueError(
                "Invalid expected NodeID hex"
            ) from exc

        if len(expected_node_id) != 32:
            raise ValueError(
                "Expected NodeID must be 32 bytes"
            )

    if args.transport == "tls":
        if not args.client_cert or not args.peer_cert:
            raise ValueError(
                "TLS requires --client-cert and --peer-cert"
            )

        if expected_node_id is None:
            raise ValueError(
                "TLS requires --expected-node-id"
            )

        ssl_context = create_client_identity_ssl_context(
            identity=identity,
            cert_path=Path(args.client_cert),
            trusted_certificates=[
                Path(args.peer_cert)
            ],
        )




    response = await send_request(
        host=args.host,
        port=args.port,
        frame=frame,
        connect_timeout=3.0,
        response_timeout=5.0,
        protocol_version=PROTOCOL_VERSION,
        max_frame_payload=65_536,
        local_node_label=identity.node_id.hex()[:12],
        ssl_context=ssl_context,
        expected_node_id=expected_node_id,
    )

    if response.request_id != request_id:
        raise RuntimeError(
            "Response request_id mismatch"
        )

    print(
        f"Received {response.message_type.name}"
    )

    print(
        f"request_id={response.request_id.hex()}"
    )


    if response.message_type == MessageType.PONG:
        pong = decode_pong(response.payload)

        if pong["ping_timestamp_ms"] != timestamp_ms:
            raise RuntimeError(
                "PONG contains unexpected ping_timestamp_ms"
            )

        print(
            "PONG payload:"
        )
        print(
            f"  responder={pong['responder']}"
        )
        print(
            f"  ping_timestamp_ms="
            f"{pong['ping_timestamp_ms']}"
        )
        print(
            f"  responder_timestamp_ms="
            f"{pong['responder_timestamp_ms']}"
        )

    elif response.message_type == MessageType.ERROR:
        error = decode_error(response.payload)

        print(
            f"ERROR code={error['code']}"
        )
        print(
            f"ERROR message={error['message']}"
        )

    else:
        raise RuntimeError(
            "Unexpected response type: "
            f"{response.message_type.name}"
        )


if __name__ == "__main__":
    asyncio.run(main())