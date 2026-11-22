
import asyncio

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives import serialization

from p2p.identity.identity import calculate_node_id


class TLSPeerError(Exception):
    """Ошибка проверки TLS-идентичности узла."""


def get_tls_peer_node_id(
    writer: asyncio.StreamWriter,
) -> bytes:
    """
    Извлекает NodeID удалённого TLS-участника.

    Вызывать только для соединений с проверенным
    сертификатом и обязательным TLS 1.3.
    """

    ssl_object = writer.get_extra_info("ssl_object")

    if ssl_object is None:
        raise TLSPeerError(
            "Connection is not protected by TLS"
        )

    if ssl_object.version() != "TLSv1.3":
        raise TLSPeerError("TLS 1.3 is required")

    certificate_der = ssl_object.getpeercert(
        binary_form=True
    )

    if not certificate_der:
        raise TLSPeerError("Missing peer certificate")

    try:
        certificate = x509.load_der_x509_certificate(
            certificate_der
        )

        public_key = certificate.public_key()

        if not isinstance(public_key, Ed25519PublicKey):
            raise TLSPeerError(
                "Expected Ed25519 certificate"
            )

        public_key_bytes = public_key.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )

        return calculate_node_id(public_key_bytes)

    except (ValueError, TypeError) as exc:
        raise TLSPeerError(
            "Invalid peer certificate"
        ) from exc


def verify_tls_peer(
    writer: asyncio.StreamWriter,
    expected_node_id: bytes,
) -> bytes:
    """Проверяет соответствие TLS-партнёра ожидаемому NodeID."""

    if (
        not isinstance(expected_node_id, bytes)
        or len(expected_node_id) != 32
    ):
        raise TLSPeerError("Invalid expected NodeID")

    actual_node_id = get_tls_peer_node_id(writer)

    if actual_node_id != expected_node_id:
        raise TLSPeerError(
            "Peer NodeID does not match expected NodeID"
        )

    return actual_node_id


def verify_allowed_tls_peer(
    writer: asyncio.StreamWriter,
    allowed_node_ids: set[bytes],
) -> bytes:
    """
    Проверяет, что подключившийся узел
    находится в разрешённом списке.
    """

    if not allowed_node_ids:
        raise TLSPeerError(
            "No authorized TLS peers configured"
        )

    node_id = get_tls_peer_node_id(writer)

    if node_id not in allowed_node_ids:
        raise TLSPeerError(
            "TLS peer is not authorized"
        )

    return node_id
