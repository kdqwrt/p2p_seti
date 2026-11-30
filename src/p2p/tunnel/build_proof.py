
from __future__ import annotations

import hashlib

import msgpack

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PublicKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.tunnel.models import Tunnel
from p2p.tunnel.route_selector import SelectedRoute


BUILD_DOMAIN = b"p2p-tunnel-build-v1"
CONFIRM_DOMAIN = b"p2p-tunnel-confirm-v1"

SIGNATURE_SIZE = 64
DIGEST_SIZE = 32


class BuildProofError(ValueError):
    """Ошибка проверки подтверждения построения."""


def build_digest(
    tunnel: Tunnel,
    selected: SelectedRoute,
) -> bytes:
    """Вычисляет отпечаток параметров построения."""

    if tunnel.route != selected.route:
        raise BuildProofError("Tunnel route mismatch")

    payload = [
        BUILD_DOMAIN,
        tunnel.tunnel_id,
        tunnel.ttl_seconds,
        round(tunnel.created_at * 1000),
        [
            [
                contact.node_id,
                contact.identity_algorithm,
                contact.identity_public_key,
                contact.host,
                contact.port,
            ]
            for contact in selected.contacts
        ],
    ]

    encoded = msgpack.packb(
        payload,
        use_bin_type=True,
    )

    return hashlib.sha256(encoded).digest()


def confirmation_data(
    digest: bytes,
    node_id: bytes,
    hop_index: int,
) -> bytes:
    """Формирует данные для подписи участника."""

    if not isinstance(digest, bytes):
        raise BuildProofError("Invalid build digest")

    if len(digest) != DIGEST_SIZE:
        raise BuildProofError("Invalid build digest")

    if (
        not isinstance(node_id, bytes)
        or len(node_id) != 32
    ):
        raise BuildProofError("Invalid NodeID")

    if (
        type(hop_index) is not int
        or not 0 <= hop_index <= 255
    ):
        raise BuildProofError("Invalid hop_index")

    return msgpack.packb(
        [
            CONFIRM_DOMAIN,
            digest,
            node_id,
            hop_index,
        ],
        use_bin_type=True,
    )


def create_confirmation(
    identity: NodeIdentity,
    tunnel: Tunnel,
    selected: SelectedRoute,
) -> dict:
    """Создаёт подписанное подтверждение узла."""

    if identity.node_id not in tunnel.route.nodes:
        raise BuildProofError(
            "Identity is not part of tunnel route"
        )

    hop_index = tunnel.route.index_of(
        identity.node_id
    )

    contact = selected.contacts[hop_index]

    if contact.identity_public_key != identity.public_key:
        raise BuildProofError("Identity key mismatch")

    digest = build_digest(
        tunnel,
        selected,
    )

    data = confirmation_data(
        digest,
        identity.node_id,
        hop_index,
    )

    return {
        "node_id": identity.node_id,
        "hop_index": hop_index,
        "signature": identity.sign(data),
    }


def verify_confirmation(
    confirmation: dict,
    tunnel: Tunnel,
    selected: SelectedRoute,
) -> bytes:
    """Проверяет подпись одного участника."""

    if not isinstance(confirmation, dict):
        raise BuildProofError(
            "Confirmation must be a map"
        )

    if set(confirmation) != {
        "node_id",
        "hop_index",
        "signature",
    }:
        raise BuildProofError(
            "Invalid confirmation fields"
        )

    node_id = confirmation["node_id"]
    hop_index = confirmation["hop_index"]
    signature = confirmation["signature"]

    if (
        type(hop_index) is not int
        or not 0 <= hop_index < len(selected.contacts)
    ):
        raise BuildProofError("Invalid hop_index")

    if (
        not isinstance(signature, bytes)
        or len(signature) != SIGNATURE_SIZE
    ):
        raise BuildProofError(
            "Invalid signature size"
        )

    contact = selected.contacts[hop_index]

    if contact.node_id != node_id:
        raise BuildProofError(
            "Confirmation NodeID mismatch"
        )

    digest = build_digest(
        tunnel,
        selected,
    )

    data = confirmation_data(
        digest,
        node_id,
        hop_index,
    )

    try:
        public_key = (
            Ed25519PublicKey.from_public_bytes(
                contact.identity_public_key
            )
        )

        public_key.verify(
            signature,
            data,
        )

    except (InvalidSignature, ValueError) as exc:
        raise BuildProofError(
            "Invalid confirmation signature"
        ) from exc

    return node_id


def verify_confirmations(
    confirmations: list[dict],
    tunnel: Tunnel,
    selected: SelectedRoute,
    *,
    first_hop: int = 1,
) -> tuple[bytes, ...]:
    """Проверяет полную последовательность подтверждений."""

    if not isinstance(confirmations, list):
        raise BuildProofError(
            "Confirmations must be a list"
        )

    if (
        type(first_hop) is not int
        or not 0 <= first_hop < len(selected.contacts)
    ):
        raise BuildProofError("Invalid first_hop")

    expected_contacts = selected.contacts[first_hop:]

    if len(confirmations) != len(expected_contacts):
        raise BuildProofError(
            "Incomplete confirmation chain"
        )

    confirmed_nodes = []

    for offset, confirmation in enumerate(
        confirmations
    ):
        expected_index = first_hop + offset

        node_id = verify_confirmation(
            confirmation,
            tunnel,
            selected,
        )

        if confirmation["hop_index"] != expected_index:
            raise BuildProofError(
                "Invalid confirmation order"
            )

        if node_id != selected.contacts[
            expected_index
        ].node_id:
            raise BuildProofError(
                "Unexpected confirmed node"
            )

        confirmed_nodes.append(node_id)

    return tuple(confirmed_nodes)
