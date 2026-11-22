
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.x509.oid import NameOID

from p2p.identity.identity import (
    NodeIdentity,
    calculate_node_id,
)


def create_tls_certificate(
    identity: NodeIdentity,
    state_dir: str | Path,
) -> tuple[Path, Path]:


    directory = Path(state_dir) / "tls"
    directory.mkdir(parents=True, exist_ok=True)

    cert_path = directory / "node.crt"
    key_path = directory / "node.key"

    now = datetime.now(timezone.utc)

    name = x509.Name([
        x509.NameAttribute(
            NameOID.COMMON_NAME,
            identity.node_id.hex(),
        )
    ])

    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(identity.private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=365))
        .add_extension(
            x509.BasicConstraints(ca=False, path_length=None),
            critical=True,
        )
        .sign(identity.private_key, algorithm=None)
    )

    cert_path.write_bytes(
        certificate.public_bytes(
            serialization.Encoding.PEM
        )
    )

    key_path.write_bytes(
        identity.private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )

    return cert_path, key_path


def get_node_id_from_certificate(
    certificate_bytes: bytes,
) -> bytes:


    certificate = x509.load_pem_x509_certificate(
        certificate_bytes
    )

    public_key = certificate.public_key()

    public_key_bytes = public_key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )

    return calculate_node_id(public_key_bytes)


def ensure_tls_certificate(
    identity: NodeIdentity,
    state_dir: str | Path,
) -> Path:
    """
    Возвращает существующий TLS-сертификат
    или создаёт новый без сохранения приватного ключа.
    """
    directory = Path(state_dir) / "tls"
    directory.mkdir(parents=True, exist_ok=True)

    cert_path = directory / "node.crt"

    if cert_path.exists():
        certificate = x509.load_pem_x509_certificate(
            cert_path.read_bytes()
        )

        public_key = certificate.public_key()
        public_key_bytes = public_key.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )

        if calculate_node_id(public_key_bytes) != identity.node_id:
            raise ValueError(
                "TLS certificate does not match NodeID"
            )

        now = datetime.now(timezone.utc)

        if not (
            certificate.not_valid_before_utc
            <= now
            < certificate.not_valid_after_utc
        ):
            raise ValueError(
                "TLS certificate is expired or not yet valid"
            )

        # Проверяем подпись самоподписанного сертификата.
        public_key.verify(
            certificate.signature,
            certificate.tbs_certificate_bytes,
        )

        if certificate.issuer != certificate.subject:
            raise ValueError(
                "Expected self-signed TLS certificate"
            )

        return cert_path

    now = datetime.now(timezone.utc)

    name = x509.Name([
        x509.NameAttribute(
            NameOID.COMMON_NAME,
            identity.node_id.hex(),
        )
    ])

    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(identity.private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=365))
        .add_extension(
            x509.BasicConstraints(
                ca=False,
                path_length=None,
            ),
            critical=True,
        )
        .sign(identity.private_key, algorithm=None)
    )

    cert_path.write_bytes(
        certificate.public_bytes(
            serialization.Encoding.PEM
        )
    )

    return cert_path
