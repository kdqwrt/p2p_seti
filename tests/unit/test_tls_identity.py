
from cryptography import x509
from cryptography.hazmat.primitives import serialization

from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import (
    create_tls_certificate,
    get_node_id_from_certificate,
)


def test_tls_certificate_creation(tmp_path):
    """Сертификат создаётся для существующей Ed25519 identity."""

    identity = load_or_create_identity(tmp_path / "node1")

    cert_path, key_path = create_tls_certificate(
        identity,
        tmp_path / "node1",
    )

    assert cert_path.exists()
    assert key_path.exists()

    certificate_bytes = cert_path.read_bytes()

    certificate = x509.load_pem_x509_certificate(
        certificate_bytes
    )

    certificate_public_key = (
        certificate.public_key().public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )
    )

    assert certificate_public_key == identity.public_key

    certificate_node_id = get_node_id_from_certificate(
        certificate_bytes
    )

    assert certificate_node_id == identity.node_id


def test_tls_certificate_keeps_identity(tmp_path):
    """Один и тот же узел сохраняет NodeID после перезапуска."""

    state_dir = tmp_path / "node1"

    first_identity = load_or_create_identity(state_dir)

    cert_path, _ = create_tls_certificate(
        first_identity,
        state_dir,
    )

    first_node_id = get_node_id_from_certificate(
        cert_path.read_bytes()
    )

    restarted_identity = load_or_create_identity(state_dir)

    assert restarted_identity.node_id == first_node_id


def test_tls_certificates_have_different_node_ids(tmp_path):
    """Разные узлы получают разные TLS-идентичности."""

    identity1 = load_or_create_identity(tmp_path / "node1")
    identity2 = load_or_create_identity(tmp_path / "node2")

    cert1, _ = create_tls_certificate(
        identity1,
        tmp_path / "node1",
    )

    cert2, _ = create_tls_certificate(
        identity2,
        tmp_path / "node2",
    )

    node_id1 = get_node_id_from_certificate(
        cert1.read_bytes()
    )

    node_id2 = get_node_id_from_certificate(
        cert2.read_bytes()
    )

    assert node_id1 != node_id2



def test_tls_certificate_reused_without_private_key(tmp_path):
    """Сертификат сохраняется между запусками."""

    from p2p.identity.tls_identity import (
        ensure_tls_certificate,
    )

    state_dir = tmp_path / "node1"

    identity = load_or_create_identity(state_dir)

    cert_path = ensure_tls_certificate(
        identity,
        state_dir,
    )

    original_certificate = cert_path.read_bytes()

    # Повторно загружаем идентичность узла.
    restarted_identity = load_or_create_identity(state_dir)

    restored_cert_path = ensure_tls_certificate(
        restarted_identity,
        state_dir,
    )

    assert restored_cert_path == cert_path
    assert restored_cert_path.read_bytes() == original_certificate

    assert get_node_id_from_certificate(
        original_certificate
    ) == identity.node_id

    # Дополнительный постоянный ключ не создаётся.
    assert not (state_dir / "tls" / "node.key").exists()
