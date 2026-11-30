from __future__ import annotations

import msgpack

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PublicKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.tunnel.models import Tunnel
from p2p.tunnel.route_selector import SelectedRoute

from p2p.tunnel.build_proof import (
    BuildProofError,
    build_digest,
    verify_confirmations,
)

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)


COMMIT_DOMAIN = b"p2p-tunnel-commit-v1"


class CommitProofError(ValueError):
    """Ошибка проверки команды активации."""


def commit_data(
    tunnel: Tunnel,
    selected: SelectedRoute,
    confirmations: list[dict],
) -> bytes:
    """Формирует канонические данные для подписи COMMIT."""

    try:
        verify_confirmations(
            confirmations,
            tunnel,
            selected,
            first_hop=1,
        )

        digest = build_digest(
            tunnel,
            selected,
        )

    except BuildProofError as exc:
        raise CommitProofError(
            "Invalid confirmation chain"
        ) from exc

    return msgpack.packb(
        [
            COMMIT_DOMAIN,
            digest,
            [
                [
                    confirmation["node_id"],
                    confirmation["hop_index"],
                    confirmation["signature"],
                ]
                for confirmation in confirmations
            ],
        ],
        use_bin_type=True,
    )


def create_commit_request(
    identity: NodeIdentity,
    tunnel: Tunnel,
    selected: SelectedRoute,
    confirmations: list[dict],
) -> dict:
    """Создаёт подписанную команду активации."""

    if identity.node_id != selected.source.node_id:
        raise CommitProofError(
            "Only source can create COMMIT"
        )

    if identity.public_key != selected.source.identity_public_key:
        raise CommitProofError(
            "Source identity key mismatch"
        )

    if tunnel.is_expired():
        raise CommitProofError(
            "Tunnel TTL expired"
        )

    data = commit_data(
        tunnel,
        selected,
        confirmations,
    )

    payload = {
        "tunnel_id": tunnel.tunnel_id,
        "hop_index": 1,
        "confirmations": [
            dict(item)
            for item in confirmations
        ],
        "source_signature": identity.sign(data),
    }

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_COMMIT,
        payload,
    )

    return decode_tunnel_message(
        MessageType.TUNNEL_COMMIT,
        encoded,
    )


def verify_commit_request(
    payload: dict,
    tunnel: Tunnel,
    selected: SelectedRoute,
    *,
    local_node_id: bytes,
    peer_node_id: bytes,
) -> tuple[bytes, ...]:
    """Проверяет команду активации и весь маршрут."""

    try:
        encoded = encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            payload,
        )

        payload = decode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            encoded,
        )

    except PayloadError as exc:
        raise CommitProofError(
            "Invalid COMMIT payload"
        ) from exc

    if payload["tunnel_id"] != tunnel.tunnel_id:
        raise CommitProofError(
            "COMMIT TunnelID mismatch"
        )

    if tunnel.is_expired():
        raise CommitProofError(
            "Tunnel TTL expired"
        )

    if tunnel.route != selected.route:
        raise CommitProofError(
            "Tunnel route mismatch"
        )

    hop_index = payload["hop_index"]

    if not 1 <= hop_index < len(selected.contacts):
        raise CommitProofError(
            "Invalid COMMIT hop_index"
        )

    if selected.contacts[hop_index].node_id != local_node_id:
        raise CommitProofError(
            "Invalid COMMIT recipient"
        )

    if selected.contacts[hop_index - 1].node_id != peer_node_id:
        raise CommitProofError(
            "Invalid previous hop"
        )

    confirmations = payload["confirmations"]

    data = commit_data(
        tunnel,
        selected,
        confirmations,
    )

    try:
        public_key = Ed25519PublicKey.from_public_bytes(
            selected.source.identity_public_key
        )

        public_key.verify(
            payload["source_signature"],
            data,
        )

    except (InvalidSignature, ValueError) as exc:
        raise CommitProofError(
            "Invalid COMMIT source signature"
        ) from exc

    return tuple(
        confirmation["node_id"]
        for confirmation in confirmations
    )


def forward_commit_request(
    payload: dict,
    tunnel: Tunnel,
    selected: SelectedRoute,
    *,
    local_node_id: bytes,
    peer_node_id: bytes,
) -> dict:
    """Передаёт проверенный COMMIT следующему участнику."""

    verify_commit_request(
        payload,
        tunnel,
        selected,
        local_node_id=local_node_id,
        peer_node_id=peer_node_id,
    )

    next_index = payload["hop_index"] + 1

    if next_index >= len(selected.contacts):
        raise CommitProofError(
            "Destination cannot forward COMMIT"
        )

    forwarded = {
        "tunnel_id": payload["tunnel_id"],
        "hop_index": next_index,
        "confirmations": [
            dict(item)
            for item in payload["confirmations"]
        ],
        "source_signature": payload["source_signature"],
    }

    encode_tunnel_message(
        MessageType.TUNNEL_COMMIT,
        forwarded,
    )

    return forwarded
