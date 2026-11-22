
import ssl

import pytest

from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import create_tls_certificate
from p2p.identity.tls_context import (
    create_client_ssl_context,
    create_server_ssl_context,
)


def make_tls_identity(tmp_path, name):
    state_dir = tmp_path / name
    identity = load_or_create_identity(state_dir)

    cert, key = create_tls_certificate(
        identity,
        state_dir,
    )

    return identity, cert, key


def test_server_tls_context(tmp_path):
    _, cert1, key1 = make_tls_identity(tmp_path, "node1")
    _, cert2, _ = make_tls_identity(tmp_path, "node2")

    context = create_server_ssl_context(
        cert1,
        key1,
        [cert2],
    )

    assert context.minimum_version == ssl.TLSVersion.TLSv1_3
    assert context.maximum_version == ssl.TLSVersion.TLSv1_3
    assert context.verify_mode == ssl.CERT_REQUIRED


def test_client_tls_context(tmp_path):
    _, cert1, key1 = make_tls_identity(tmp_path, "node1")
    _, cert2, _ = make_tls_identity(tmp_path, "node2")

    context = create_client_ssl_context(
        cert1,
        key1,
        [cert2],
    )

    assert context.minimum_version == ssl.TLSVersion.TLSv1_3
    assert context.maximum_version == ssl.TLSVersion.TLSv1_3
    assert context.verify_mode == ssl.CERT_REQUIRED


def test_tls_context_rejects_empty_trust_list(tmp_path):
    _, cert, key = make_tls_identity(tmp_path, "node1")

    with pytest.raises(ValueError):
        create_server_ssl_context(cert, key, [])

    with pytest.raises(ValueError):
        create_client_ssl_context(cert, key, [])



def test_load_identity_into_ssl_context(tmp_path):
    """TLS-контекст загружает ключ через временный PEM-файл."""

    import ssl

    from p2p.identity.identity import load_or_create_identity
    from p2p.identity.tls_identity import create_tls_certificate
    from p2p.identity.tls_context import (
        load_identity_into_ssl_context,
    )

    state_dir = tmp_path / "node1"
    identity = load_or_create_identity(state_dir)

    cert_path, key_path = create_tls_certificate(
        identity,
        state_dir,
    )

    # Удаляем дополнительную копию ключа.
    key_path.unlink()

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

    # Загрузка должна работать без tls/node.key.
    load_identity_into_ssl_context(
        context,
        cert_path,
        identity,
    )

    assert not key_path.exists()

    # Если сертификат и ключ не соответствуют друг другу,
    # load_cert_chain() вызовет исключение.
    assert context.cert_store_stats()["x509_ca"] == 0



from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_server_identity_ssl_context,
    create_client_identity_ssl_context,
)


def test_server_identity_ssl_context(tmp_path):
    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

    context = create_server_identity_ssl_context(
        identity1,
        cert1,
        [cert2],
    )

    assert context.minimum_version == ssl.TLSVersion.TLSv1_3
    assert context.maximum_version == ssl.TLSVersion.TLSv1_3
    assert context.verify_mode == ssl.CERT_REQUIRED

    assert not (state1 / "tls" / "node.key").exists()


def test_client_identity_ssl_context(tmp_path):
    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

    context = create_client_identity_ssl_context(
        identity1,
        cert1,
        [cert2],
    )

    assert context.minimum_version == ssl.TLSVersion.TLSv1_3
    assert context.maximum_version == ssl.TLSVersion.TLSv1_3
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is False

    assert not (state1 / "tls" / "node.key").exists()



def test_temporary_tls_key_removed_on_error(
    tmp_path,
    monkeypatch,
):
    """Временный приватный ключ удаляется при ошибке SSLContext."""

    import ssl
    from pathlib import Path

    import p2p.identity.tls_context as tls_module
    from p2p.identity.identity import load_or_create_identity

    state_dir = tmp_path / "node"
    identity = load_or_create_identity(state_dir)

    temporary_directory = tmp_path / "temp"
    temporary_directory.mkdir()

    # Создаём временный файл только в каталоге теста.
    original_mkstemp = tls_module.tempfile.mkstemp

    def controlled_mkstemp(*args, **kwargs):
        kwargs["dir"] = temporary_directory
        return original_mkstemp(*args, **kwargs)

    monkeypatch.setattr(
        tls_module.tempfile,
        "mkstemp",
        controlled_mkstemp,
    )

    # Отсутствующий сертификат должен вызвать ошибку.
    missing_certificate = tmp_path / "missing.crt"

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

    with pytest.raises((OSError, ssl.SSLError)):
        tls_module.load_identity_into_ssl_context(
            context,
            missing_certificate,
            identity,
        )

    # После исключения приватный PEM не должен остаться.
    remaining_files = list(
        temporary_directory.glob("p2p-tls-key-*.pem")
    )

    assert remaining_files == []
