import argparse
import asyncio
import logging
from pathlib import Path

from p2p.config import ConfigError, NodeConfig
from p2p.node.node import Node
from p2p.cli.console import NodeConsole
from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import (
    ensure_tls_certificate,
    get_node_id_from_certificate,
)
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Secure P2P overlay node"
    )

    parser.add_argument(
        "--config",
        required=True,
        help="Path to node configuration file",
    )
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="Enable interactive node console",
    )

    return parser.parse_args()


def configure_logging(
        config: NodeConfig,
        *,
        interactive: bool = False,
) -> None:

    log_path = Path(config.log_file)

    # Создаём папку logs, если её ещё нет.
    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    log_level = getattr(
        logging,
        config.log_level.upper(),
        logging.INFO,
    )

    formatter = logging.Formatter(
        "%(asctime)s "
        "%(levelname)s "
        "%(name)s "
        "%(message)s"
    )

    # Логи в терминал.
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    if interactive:
        console_handler.setLevel(logging.WARNING)

    # Те же логи в файл.
    file_handler = logging.FileHandler(
        log_path,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    logging.basicConfig(
        level=log_level,
        handlers=[
            console_handler,
            file_handler,
        ],
    )



def create_node_tls_settings(config: NodeConfig):
    """Подготавливает TLS-контексты и доверенные NodeID."""

    # Используем постоянную идентичность узла.
    identity = load_or_create_identity(
        config.node_state_dir
    )

    # Создаём или проверяем локальный сертификат.
    # Постоянный файл node.key не создаётся.
    cert_path = ensure_tls_certificate(
        identity,
        config.node_state_dir,
    )

    trusted_certificates = []
    allowed_node_ids = set()

    for peer in config.tls_peers:
        expected_node_id = bytes.fromhex(
            peer["node_id"]
        )

        trusted_cert_path = Path(
            peer["cert_path"]
        )

        if not trusted_cert_path.is_file():
            raise ConfigError(
                f"Trusted TLS certificate not found: "
                f"{trusted_cert_path}"
            )

        certificate_bytes = trusted_cert_path.read_bytes()

        actual_node_id = get_node_id_from_certificate(
            certificate_bytes
        )

        # Сертификат должен соответствовать
        # заранее разрешённому NodeID.
        if actual_node_id != expected_node_id:
            raise ConfigError(
                "Trusted TLS certificate NodeID mismatch: "
                f"{trusted_cert_path}"
            )

        if actual_node_id == identity.node_id:
            raise ConfigError(
                "Local NodeID cannot be a remote TLS peer"
            )

        trusted_certificates.append(
            trusted_cert_path
        )
        allowed_node_ids.add(
            expected_node_id
        )

    client_ssl = create_client_identity_ssl_context(
        identity,
        cert_path,
        trusted_certificates,
    )

    server_ssl = create_server_identity_ssl_context(
        identity,
        cert_path,
        trusted_certificates,
    )

    return client_ssl, server_ssl, allowed_node_ids



async def run_node(
        config: NodeConfig,
        *,
        interactive: bool = False,
) -> None:

    if config.transport_mode == "tls":
        client_ssl, server_ssl, allowed_ids = (
            create_node_tls_settings(config)
        )

        node = Node(
            config,
            tls_client_context=client_ssl,
            tls_server_context=server_ssl,
            allowed_node_ids=allowed_ids,
        )

        logging.info(
            "Transport mode: TLS 1.3"
        )

    elif config.transport_mode == "ake":
        node = Node(config)

        logging.info(
            "Transport mode: custom AKE over TCP"
        )

        logging.info(
            "AKE algorithms: Ed25519, X25519, "
            "HKDF-SHA256, AES-256-GCM"
        )

    elif config.transport_mode == "tcp":
        node = Node(config)

        logging.warning(
            "Transport mode: unencrypted TCP"
        )

    else:
        raise ConfigError(
            "Unsupported transport mode"
        )

    try:
        await node.start()
        if interactive:
            console = NodeConsole(node)
            await console.run()
        else:
            await node.run()
    finally:
        await node.stop()


def main() -> None:
    args = parse_args()

    try:
        config = NodeConfig.from_file(
            args.config
        )

    except ConfigError as exc:
        raise SystemExit(
            f"Configuration error: {exc}"
        )

    configure_logging(
        config,
        interactive=args.interactive,
    )

    try:
        asyncio.run(
            run_node(
                config,
                interactive=args.interactive,
            )
        )

    except KeyboardInterrupt:
        logging.info(
            "Node stopped by user"
        )


if __name__ == "__main__":
    main()