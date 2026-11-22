import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


class ConfigError(Exception):
    """Ошибка конфигурации узла."""



@dataclass(slots=True)
class NodeConfig:
    node_state_dir: str
    listen_host: str
    listen_port: int
    bootstrap_peers: list[dict[str, Any]]

    node_id_bits: int
    k_bucket_size: int
    alpha: int

    connect_timeout_ms: int
    read_timeout_ms: int
    ping_timeout_ms: int

    max_frame_payload: int
    protocol_version: int

    log_level: str
    log_file: str
    transport_mode: str = "tcp"
    tls_peers: list[dict[str, str]] = field(default_factory=list)

    @classmethod
    def from_file(cls, path: str | Path) -> "NodeConfig":
        config_path = Path(path)

        if not config_path.exists():
            raise ConfigError(
                f"Config file does not exist: {config_path}"
            )

        try:
            with config_path.open(
                "r",
                encoding="utf-8",
            ) as file:
                data = json.load(file)

        except json.JSONDecodeError as exc:
            raise ConfigError(
                f"Invalid JSON in config file: {config_path}"
            ) from exc

        try:
            config = cls(
                node_state_dir=data["node_state_dir"],
                listen_host=data["listen_host"],
                listen_port=data["listen_port"],
                bootstrap_peers=data["bootstrap_peers"],
                node_id_bits=data["node_id_bits"],
                k_bucket_size=data["k_bucket_size"],
                alpha=data["alpha"],
                connect_timeout_ms=data["connect_timeout_ms"],
                read_timeout_ms=data["read_timeout_ms"],
                ping_timeout_ms=data["ping_timeout_ms"],
                max_frame_payload=data["max_frame_payload"],
                protocol_version=data["protocol_version"],
                log_level=data["log_level"],
                log_file=data["log_file"],
                transport_mode=data["transport_mode"],
                tls_peers=data.get("tls_peers", []),
            )

        except KeyError as exc:
            raise ConfigError(
                f"Missing required config field: {exc.args[0]}"
            ) from exc

        config.validate()

        return config

    def validate(self) -> None:
        if not isinstance(self.listen_port, int):
            raise ConfigError(
                "listen_port must be an integer"
            )

        if not 1 <= self.listen_port <= 65535:
            raise ConfigError(
                "listen_port must be between 1 and 65535"
            )

        if self.node_id_bits != 256:
            raise ConfigError(
                "node_id_bits must be 256"
            )

        if self.k_bucket_size <= 0:
            raise ConfigError(
                "k_bucket_size must be greater than 0"
            )

        if self.alpha <= 0:
            raise ConfigError(
                "alpha must be greater than 0"
            )

        if self.connect_timeout_ms <= 0:
            raise ConfigError(
                "connect_timeout_ms must be greater than 0"
            )

        if self.read_timeout_ms <= 0:
            raise ConfigError(
                "read_timeout_ms must be greater than 0"
            )

        if self.ping_timeout_ms <= 0:
            raise ConfigError(
                "ping_timeout_ms must be greater than 0"
            )

        if self.max_frame_payload <= 0:
            raise ConfigError(
                "max_frame_payload must be greater than 0"
            )

        if not 0 <= self.protocol_version <= 255:
            raise ConfigError(
                "protocol_version must fit into 1 byte"
            )

        if not isinstance(self.bootstrap_peers, list):
            raise ConfigError(
                "bootstrap_peers must be a list"
            )


        for index, peer in enumerate(self.bootstrap_peers):
            if not isinstance(peer, dict):
                raise ConfigError(
                    f"bootstrap_peers[{index}] must be an object"
                )

            host = peer.get("host")
            port = peer.get("port")

            if not isinstance(host, str) or not host.strip():
                raise ConfigError(
                    f"bootstrap_peers[{index}].host must be a string"
                )

            if (
                type(port) is not int
                or not 1 <= port <= 65535
            ):
                raise ConfigError(
                    f"bootstrap_peers[{index}].port must be between 1 and 65535"
                )

            # NodeID необязателен для старого TCP-режима.
            # В TLS-режиме его наличие проверит Node.
            if "node_id" in peer:
                node_id = peer["node_id"]

                if not isinstance(node_id, str):
                    raise ConfigError(
                        f"bootstrap_peers[{index}].node_id must be a string"
                    )

                if len(node_id) != 64:
                    raise ConfigError(
                        f"bootstrap_peers[{index}].node_id must be 64 hex characters"
                    )

                try:
                    bytes.fromhex(node_id)
                except ValueError as exc:
                    raise ConfigError(
                        f"bootstrap_peers[{index}].node_id must be hexadecimal"
                    ) from exc

            if self.transport_mode not in ("tcp", "tls"):
                raise ConfigError(
                    "transport_mode must be 'tcp' or 'tls'"
                )

            if not isinstance(self.tls_peers, list):
                raise ConfigError(
                    "tls_peers must be a list"
                )

            if self.transport_mode == "tls" and not self.tls_peers:
                raise ConfigError(
                    "TLS mode requires at least one trusted peer"
                )

            seen_node_ids = set()

            for index, peer in enumerate(self.tls_peers):
                if not isinstance(peer, dict):
                    raise ConfigError(
                        f"tls_peers[{index}] must be an object"
                    )

                node_id = peer.get("node_id")
                cert_path = peer.get("cert_path")

                if (
                        not isinstance(node_id, str)
                        or len(node_id) != 64
                ):
                    raise ConfigError(
                        f"tls_peers[{index}].node_id must be 64 hex characters"
                    )

                try:
                    node_id_bytes = bytes.fromhex(node_id)
                except ValueError as exc:
                    raise ConfigError(
                        f"tls_peers[{index}].node_id must be hexadecimal"
                    ) from exc

                if node_id_bytes in seen_node_ids:
                    raise ConfigError(
                        "Duplicate trusted TLS NodeID"
                    )

                seen_node_ids.add(node_id_bytes)

                if (
                        not isinstance(cert_path, str)
                        or not cert_path.strip()
                ):
                    raise ConfigError(
                        f"tls_peers[{index}].cert_path must be a non-empty string"
                    )

    @property
    def connect_timeout(self) -> float:
        return self.connect_timeout_ms / 1000

    @property
    def read_timeout(self) -> float:
        return self.read_timeout_ms / 1000

    @property
    def ping_timeout(self) -> float:
        return self.ping_timeout_ms / 1000