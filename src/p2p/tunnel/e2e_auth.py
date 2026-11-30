
from __future__ import annotations

import secrets

import msgpack

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
)

from p2p.identity.identity import (
    NodeIdentity,
    IdentityError,
    calculate_node_id,
)

from p2p.tunnel.e2e import (
    E2EError,
    E2E_DOMAIN,
    E2E_VERSION,
    check_bytes,
    generate_ephemeral_key,
    ephemeral_public_key,
    create_transcript,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    validate_e2e_message,
)


def verify_identity_signature(
    *,
    node_id: bytes,
    public_key: bytes,
    signature: bytes,
    data: bytes,
) -> None:

    check_bytes(node_id, 32, "NodeID")
    check_bytes(public_key, 32, "identity public key")
    check_bytes(signature, 64, "signature")

    try:

        calculated_node_id = calculate_node_id(
            public_key
        )

        if calculated_node_id != node_id:
            raise E2EError(
                "E2E identity NodeID mismatch"
            )

        key = Ed25519PublicKey.from_public_bytes(
            public_key
        )

        key.verify(signature, data)

    except (
        InvalidSignature,
        IdentityError,
        ValueError,
    ) as exc:

        raise E2EError(
            "Invalid E2E identity signature"
        ) from exc


def hello_signature_data(
    payload: dict,
) -> bytes:

    return msgpack.packb(
        [
            E2E_DOMAIN,
            E2E_VERSION,
            b"HELLO",
            payload["tunnel_id"],
            payload["source_node_id"],
            payload["destination_node_id"],
            payload["source_ephemeral"],
            payload["source_nonce"],
        ],
        use_bin_type=True,
    )


def response_signature_data(
    transcript: bytes,
) -> bytes:

    check_bytes(
        transcript,
        32,
        "transcript",
    )

    return msgpack.packb(
        [
            E2E_DOMAIN,
            E2E_VERSION,
            b"RESPONSE",
            transcript,
        ],
        use_bin_type=True,
    )


def check_endpoints(
    payload: dict,
    *,
    tunnel_id: bytes,
    source_node_id: bytes,
    destination_node_id: bytes,
) -> None:

    check_bytes(tunnel_id, 16, "TunnelID")
    check_bytes(source_node_id, 32, "source NodeID")
    check_bytes(destination_node_id, 32, "destination NodeID")

    if payload["tunnel_id"] != tunnel_id:
        raise E2EError(
            "E2E TunnelID mismatch"
        )

    if payload["source_node_id"] != source_node_id:
        raise E2EError(
            "E2E source NodeID mismatch"
        )

    if (
        payload["destination_node_id"]
        != destination_node_id
    ):
        raise E2EError(
            "E2E destination NodeID mismatch"
        )


def create_hello(
    *,
    identity: NodeIdentity,
    tunnel_id: bytes,
    destination_node_id: bytes,
) -> tuple[X25519PrivateKey, dict]:

    private_key = generate_ephemeral_key()

    payload = {
        "tunnel_id": tunnel_id,
        "source_node_id": identity.node_id,
        "destination_node_id": destination_node_id,
        "source_ephemeral": ephemeral_public_key(
            private_key
        ),
        "source_nonce": secrets.token_bytes(32),
        "signature": b"\x00" * 64,
    }

    validate_e2e_message(
        E2EMessageType.HELLO,
        payload,
    )

    payload["signature"] = identity.sign(
        hello_signature_data(payload)
    )

    return private_key, payload


def verify_hello(
    payload: dict,
    *,
    tunnel_id: bytes,
    source_node_id: bytes,
    destination_node_id: bytes,
    source_public_key: bytes,
) -> None:

    validate_e2e_message(
        E2EMessageType.HELLO,
        payload,
    )

    check_endpoints(
        payload,
        tunnel_id=tunnel_id,
        source_node_id=source_node_id,
        destination_node_id=destination_node_id,
    )

    verify_identity_signature(
        node_id=source_node_id,
        public_key=source_public_key,
        signature=payload["signature"],
        data=hello_signature_data(payload),
    )


def make_transcript(
    hello: dict,
    response: dict,
) -> bytes:

    return create_transcript(
        tunnel_id=hello["tunnel_id"],
        source_node_id=hello["source_node_id"],
        destination_node_id=hello["destination_node_id"],
        source_ephemeral=hello["source_ephemeral"],
        destination_ephemeral=response[
            "destination_ephemeral"
        ],
        source_nonce=hello["source_nonce"],
        destination_nonce=response[
            "destination_nonce"
        ],
    )


def create_response(
    *,
    identity: NodeIdentity,
    hello: dict,
    tunnel_id: bytes,
    source_node_id: bytes,
    source_public_key: bytes,
) -> tuple[X25519PrivateKey, dict]:

    # Получатель сначала проверяет HELLO.
    verify_hello(
        hello,
        tunnel_id=tunnel_id,
        source_node_id=source_node_id,
        destination_node_id=identity.node_id,
        source_public_key=source_public_key,
    )

    private_key = generate_ephemeral_key()

    response = {
        "tunnel_id": tunnel_id,
        "source_node_id": source_node_id,
        "destination_node_id": identity.node_id,
        "destination_ephemeral": ephemeral_public_key(
            private_key
        ),
        "destination_nonce": secrets.token_bytes(32),
        "transcript": b"\x00" * 32,
        "signature": b"\x00" * 64,
    }

    transcript = make_transcript(
        hello,
        response,
    )

    response["transcript"] = transcript

    response["signature"] = identity.sign(
        response_signature_data(transcript)
    )

    validate_e2e_message(
        E2EMessageType.RESPONSE,
        response,
    )

    return private_key, response


def verify_response(
    response: dict,
    *,
    hello: dict,
    tunnel_id: bytes,
    source_node_id: bytes,
    destination_node_id: bytes,
    destination_public_key: bytes,
) -> bytes:

    validate_e2e_message(
        E2EMessageType.HELLO,
        hello,
    )

    validate_e2e_message(
        E2EMessageType.RESPONSE,
        response,
    )

    check_endpoints(
        hello,
        tunnel_id=tunnel_id,
        source_node_id=source_node_id,
        destination_node_id=destination_node_id,
    )

    check_endpoints(
        response,
        tunnel_id=tunnel_id,
        source_node_id=source_node_id,
        destination_node_id=destination_node_id,
    )

    expected_transcript = make_transcript(
        hello,
        response,
    )

    if response["transcript"] != expected_transcript:
        raise E2EError(
            "E2E transcript mismatch"
        )

    verify_identity_signature(
        node_id=destination_node_id,
        public_key=destination_public_key,
        signature=response["signature"],
        data=response_signature_data(
            expected_transcript
        ),
    )

    return expected_transcript
