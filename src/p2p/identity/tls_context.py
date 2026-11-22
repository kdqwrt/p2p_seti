
import ssl
from pathlib import Path
import os
import tempfile
import subprocess
from cryptography.hazmat.primitives import serialization
from p2p.identity.identity import NodeIdentity

def _configure_context(
    context: ssl.SSLContext,
    cert_path: str | Path,
    key_path: str | Path,
    trusted_certificates: list[Path],
) -> ssl.SSLContext:


    if not trusted_certificates:
        raise ValueError(
            "At least one trusted peer certificate is required"
        )

    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.maximum_version = ssl.TLSVersion.TLSv1_3

    context.load_cert_chain(
        certfile=str(cert_path),
        keyfile=str(key_path),
    )

    for trusted_path in trusted_certificates:
        context.load_verify_locations(
            cafile=str(trusted_path)
        )

    context.verify_mode = ssl.CERT_REQUIRED

    return context


def create_server_ssl_context(
    cert_path: str | Path,
    key_path: str | Path,
    trusted_certificates: list[Path],
) -> ssl.SSLContext:


    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

    return _configure_context(
        context,
        cert_path,
        key_path,
        trusted_certificates,
    )


def create_client_ssl_context(
    cert_path: str | Path,
    key_path: str | Path,
    trusted_certificates: list[Path],
) -> ssl.SSLContext:


    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)


    context.check_hostname = False

    return _configure_context(
        context,
        cert_path,
        key_path,
        trusted_certificates,
    )




def load_identity_into_ssl_context(
    context: ssl.SSLContext,
    cert_path: str | Path,
    identity: NodeIdentity,
) -> None:
    """
    Загружает существующий Ed25519-ключ в SSLContext.

    Временный PEM-файл удаляется после загрузки.
    """

    pem_key = identity.private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    key_path = None

    try:
        fd, name = tempfile.mkstemp(
            prefix="p2p-tls-key-",
            suffix=".pem",
        )

        # Важно: сохраняем путь сразу после создания файла.
        key_path = Path(name)

        with os.fdopen(fd, "wb") as key_file:

            if os.name == "nt":
                import ctypes

                from ctypes import wintypes

                advapi32 = ctypes.WinDLL(
                    "advapi32",
                    use_last_error=True,
                )

                kernel32 = ctypes.WinDLL(
                    "kernel32",
                    use_last_error=True,
                )

                # Получаем SID текущего пользователя Windows.
                process = subprocess.run(
                    [
                        "whoami",
                        "/user",
                        "/fo",
                        "csv",
                        "/nh",
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )

                import csv
                import io

                row = next(
                    csv.reader(io.StringIO(process.stdout))
                )

                user_sid = row[1]

                subprocess.run(
                    [
                        "icacls",
                        str(key_path),
                        "/inheritance:r",
                        "/grant:r",
                        f"*{user_sid}:F",
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )


            # Записываем приватный ключ после настройки ACL.
            key_file.write(pem_key)

        context.load_cert_chain(
            certfile=str(cert_path),
            keyfile=str(key_path),
        )

    finally:
        if key_path is not None:
            key_path.unlink(missing_ok=True)







def create_server_identity_ssl_context(
    identity: NodeIdentity,
    cert_path: str | Path,
    trusted_certificates: list[Path],
) -> ssl.SSLContext:
    """Создаёт серверный TLS-контекст без постоянного PEM-ключа."""

    if not trusted_certificates:
        raise ValueError(
            "At least one trusted peer certificate is required"
        )

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.maximum_version = ssl.TLSVersion.TLSv1_3

    load_identity_into_ssl_context(
        context,
        cert_path,
        identity,
    )

    for trusted_path in trusted_certificates:
        context.load_verify_locations(
            cafile=str(trusted_path)
        )

    context.verify_mode = ssl.CERT_REQUIRED

    return context


def create_client_identity_ssl_context(
    identity: NodeIdentity,
    cert_path: str | Path,
    trusted_certificates: list[Path],
) -> ssl.SSLContext:
    """Создаёт клиентский TLS-контекст без постоянного PEM-ключа."""

    if not trusted_certificates:
        raise ValueError(
            "At least one trusted peer certificate is required"
        )

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

    context.check_hostname = False

    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.maximum_version = ssl.TLSVersion.TLSv1_3

    load_identity_into_ssl_context(
        context,
        cert_path,
        identity,
    )

    for trusted_path in trusted_certificates:
        context.load_verify_locations(
            cafile=str(trusted_path)
        )

    context.verify_mode = ssl.CERT_REQUIRED

    return context
