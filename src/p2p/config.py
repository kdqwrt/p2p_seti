import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from p2p.tunnel.models import (
    DEFAULT_MAX_HOPS,
    DEFAULT_TUNNEL_TTL,
    MIN_RELAY_COUNT,
)
from p2p.file_transfer.constants import (
    MIN_FILE_CHUNK_SIZE,
    MAX_FILE_CHUNK_SIZE,
    DEFAULT_FILE_CHUNK_SIZE,
    DEFAULT_MAX_FILE_SIZE,
    DEFAULT_FILE_TIMEOUT_SECONDS,
    DEFAULT_FILE_ACK_TIMEOUT_MS,
    DEFAULT_FILE_MAX_RETRIES,
    DEFAULT_MAX_ACTIVE_TRANSFERS,
)
import math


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



    ake_max_packet: int | None = None
    ake_max_message: int | None = None
    ake_handshake_timeout_ms: int | None = None

    # Конфигурация туннелей.
    tunnel_relay_count: int = MIN_RELAY_COUNT
    tunnel_max_hops: int = DEFAULT_MAX_HOPS
    tunnel_ttl_seconds: int = DEFAULT_TUNNEL_TTL

    tunnel_pool_size: int = 3

    tunnel_build_timeout_ms: int = 15000
    tunnel_ack_timeout_ms: int = 5000

    tunnel_health_check_interval_ms: int = 5000
    tunnel_failure_threshold: int = 2
    tunnel_rebuild_attempts: int = 3

    file_transfer_enabled: bool = False

    file_chunk_size: int = DEFAULT_FILE_CHUNK_SIZE

    file_max_size: int = DEFAULT_MAX_FILE_SIZE

    file_timeout_seconds: int = (
        DEFAULT_FILE_TIMEOUT_SECONDS
    )

    file_ack_timeout_ms: int = (
        DEFAULT_FILE_ACK_TIMEOUT_MS
    )

    file_max_retries: int = (
        DEFAULT_FILE_MAX_RETRIES
    )

    file_max_active_transfers: int = (
        DEFAULT_MAX_ACTIVE_TRANSFERS
    )


    relay_selection_strategy: str = "random"
    relay_profile_ema_alpha: float = 0.2
    relay_profile_max_entries: int = 4096
    relay_profile_ttl_seconds: int = 3600
    relay_diversity_mode: str = "off"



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

                ake_max_packet=data["ake_max_packet"],
                ake_max_message=data["ake_max_message"],
                ake_handshake_timeout_ms=data[
                    "ake_handshake_timeout_ms"
                ],

                transport_mode=data["transport_mode"],
                tls_peers=data.get("tls_peers", []),

                tunnel_relay_count=data.get(
                    "tunnel_relay_count",
                    MIN_RELAY_COUNT,
                ),

                tunnel_max_hops=data.get(
                    "tunnel_max_hops",
                    DEFAULT_MAX_HOPS,
                ),

                tunnel_ttl_seconds=data.get(
                    "tunnel_ttl_seconds",
                    DEFAULT_TUNNEL_TTL,
                ),

                tunnel_pool_size=data.get(
                    "tunnel_pool_size", 3
                ),

                tunnel_build_timeout_ms=data.get(
                    "tunnel_build_timeout_ms", 15000
                ),

                tunnel_ack_timeout_ms=data.get(
                    "tunnel_ack_timeout_ms", 5000
                ),

                tunnel_health_check_interval_ms=data.get(
                    "tunnel_health_check_interval_ms", 5000
                ),

                tunnel_failure_threshold=data.get(
                    "tunnel_failure_threshold", 2
                ),

                tunnel_rebuild_attempts=data.get(
                    "tunnel_rebuild_attempts", 3
                ),
                file_transfer_enabled=data.get(
                    "file_transfer_enabled",
                    False,
                ),

                file_chunk_size=data.get(
                    "file_chunk_size",
                    DEFAULT_FILE_CHUNK_SIZE,
                ),

                file_max_size=data.get(
                    "file_max_size",
                    DEFAULT_MAX_FILE_SIZE,
                ),

                file_timeout_seconds=data.get(
                    "file_timeout_seconds",
                    DEFAULT_FILE_TIMEOUT_SECONDS,
                ),

                file_ack_timeout_ms=data.get(
                    "file_ack_timeout_ms",
                    DEFAULT_FILE_ACK_TIMEOUT_MS,
                ),

                file_max_retries=data.get(
                    "file_max_retries",
                    DEFAULT_FILE_MAX_RETRIES,
                ),

                file_max_active_transfers=data.get(
                    "file_max_active_transfers",
                    DEFAULT_MAX_ACTIVE_TRANSFERS,
                ),
                relay_selection_strategy=data.get(
                    "relay_selection_strategy", "random"
                ),
                relay_profile_ema_alpha=data.get(
                    "relay_profile_ema_alpha", 0.2
                ),
                relay_profile_max_entries=data.get(
                    "relay_profile_max_entries", 4096
                ),
                relay_profile_ttl_seconds=data.get(
                    "relay_profile_ttl_seconds", 3600
                ),
                relay_diversity_mode=data.get(
                    "relay_diversity_mode", "off"
                ),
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


        # Проверка bootstrap-узлов.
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

            if type(port) is not int or not 1 <= port <= 65535:
                raise ConfigError(
                    f"bootstrap_peers[{index}].port must be between 1 and 65535"
                )

            if "node_id" in peer:
                node_id = peer["node_id"]

                if not isinstance(node_id, str) or len(node_id) != 64:
                    raise ConfigError(
                        f"bootstrap_peers[{index}].node_id must be 64 hex characters"
                    )

                try:
                    bytes.fromhex(node_id)
                except ValueError as exc:
                    raise ConfigError(
                        f"bootstrap_peers[{index}].node_id must be hexadecimal"
                    ) from exc

        # Проверка режима транспорта.
        if self.transport_mode not in ("tcp", "tls", "ake"):
            raise ConfigError(
                "transport_mode must be 'tcp', 'tls' or 'ake'"
            )

        # Проверка доверенных TLS-узлов.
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

            if not isinstance(node_id, str) or len(node_id) != 64:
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

            if not isinstance(cert_path, str) or not cert_path.strip():
                raise ConfigError(
                    f"tls_peers[{index}].cert_path must be a non-empty string"
                )

        # Проверка конфигурации туннелей.
        self.validate_tunnel_settings()
        self.validate_file_settings()
        self.validate_relay_settings()


        # Проверка конфигурации AKE.
        ake_values = (
            self.ake_max_packet,
            self.ake_max_message,
            self.ake_handshake_timeout_ms,
        )

        if all(value is None for value in ake_values):
            if self.transport_mode == "ake":
                raise ConfigError(
                    "AKE mode requires all AKE settings"
                )
            return

        if any(value is None for value in ake_values):
            raise ConfigError(
                "All three AKE settings must be specified"
            )

        try:
            self.get_ake_options()
        except (ValueError, TypeError) as exc:
            raise ConfigError(
                f"Invalid AKE configuration: {exc}"
            ) from exc

        if self.transport_mode == "ake":
            for index, peer in enumerate(self.bootstrap_peers):
                if "node_id" not in peer:
                    raise ConfigError(
                        f"AKE bootstrap peer {index} "
                        "requires a trusted NodeID"
                    )


    def validate_tunnel_settings(self) -> None:
        """Проверяет параметры туннельной подсистемы."""

        settings = {
            "tunnel_relay_count":
                self.tunnel_relay_count,

            "tunnel_max_hops":
                self.tunnel_max_hops,


            "tunnel_ttl_seconds":
                self.tunnel_ttl_seconds,

            "tunnel_pool_size":
                self.tunnel_pool_size,

            "tunnel_build_timeout_ms":
                self.tunnel_build_timeout_ms,

            "tunnel_ack_timeout_ms":
                self.tunnel_ack_timeout_ms,

            "tunnel_health_check_interval_ms":
                self.tunnel_health_check_interval_ms,

            "tunnel_failure_threshold":
                self.tunnel_failure_threshold,

            "tunnel_rebuild_attempts":
                self.tunnel_rebuild_attempts,
        }

        for name, value in settings.items():
            if type(value) is not int:
                raise ConfigError(
                    f"{name} must be an integer"
                )

            if value <= 0:
                raise ConfigError(
                    f"{name} must be greater than 0"
                )

        # Продвинутый уровень требует минимум 3 relay.
        if self.tunnel_relay_count < MIN_RELAY_COUNT:
            raise ConfigError(
                "tunnel_relay_count must be at least 3"
            )

        # Для R ретрансляторов необходимо R + 1 переходов.
        if (
                self.tunnel_max_hops
                < self.tunnel_relay_count + 1
        ):
            raise ConfigError(
                "tunnel_max_hops must be at least "
                "tunnel_relay_count + 1"
            )

        # Ограничения формата туннельного протокола.
        if self.tunnel_max_hops > 255:
            raise ConfigError(
                "tunnel_max_hops must not exceed 255"
            )

        if self.tunnel_ttl_seconds > 0xFFFFFFFF:
            raise ConfigError(
                "tunnel_ttl_seconds exceeds protocol limit"
            )

        # Продвинутый уровень требует пул из 3 туннелей.
        if self.tunnel_pool_size < 3:
            raise ConfigError(
                "tunnel_pool_size must be at least 3"
            )

        ttl_ms = self.tunnel_ttl_seconds * 1000

        if self.tunnel_build_timeout_ms >= ttl_ms:
            raise ConfigError(
                "tunnel_build_timeout_ms must be "
                "less than tunnel TTL"
            )

        if self.tunnel_ack_timeout_ms >= ttl_ms:
            raise ConfigError(
                "tunnel_ack_timeout_ms must be "
                "less than tunnel TTL"
            )

        if self.tunnel_health_check_interval_ms >= ttl_ms:
            raise ConfigError(
                "tunnel_health_check_interval_ms "
                "must be less than tunnel TTL"
            )

        failure_detection_ms = (
            self.tunnel_health_check_interval_ms
            * self.tunnel_failure_threshold
        )

        if failure_detection_ms >= ttl_ms:
            raise ConfigError(
                "Tunnel failure detection interval "
                "must be less than tunnel TTL"
            )

    def validate_file_settings(self) -> None:
        """Validate Sprint 7 file transfer settings."""

        if type(self.file_transfer_enabled) is not bool:
            raise ConfigError(
                "file_transfer_enabled must be a boolean"
            )

        settings = {
            "file_chunk_size": self.file_chunk_size,
            "file_max_size": self.file_max_size,
            "file_timeout_seconds":
                self.file_timeout_seconds,
            "file_ack_timeout_ms":
                self.file_ack_timeout_ms,
            "file_max_retries":
                self.file_max_retries,
            "file_max_active_transfers":
                self.file_max_active_transfers,
        }

        for name, value in settings.items():

            if type(value) is not int:
                raise ConfigError(
                    f"{name} must be an integer"
                )

            if value <= 0:
                raise ConfigError(
                    f"{name} must be greater than 0"
                )

        if not (
            MIN_FILE_CHUNK_SIZE
            <= self.file_chunk_size
            <= MAX_FILE_CHUNK_SIZE
        ):
            raise ConfigError(
                "file_chunk_size must be between "
                f"{MIN_FILE_CHUNK_SIZE} and "
                f"{MAX_FILE_CHUNK_SIZE} bytes"
            )

        if self.file_max_size > 0x7FFFFFFFFFFFFFFF:
            raise ConfigError(
                "file_max_size exceeds protocol limit"
            )

        if self.file_max_retries > 100:
            raise ConfigError(
                "file_max_retries must not exceed 100"
            )

        if self.file_max_active_transfers > 1024:
            raise ConfigError(
                "file_max_active_transfers "
                "must not exceed 1024"
            )

        if (
            self.file_ack_timeout_ms
            >= self.file_timeout_seconds * 1000
        ):
            raise ConfigError(
                "file_ack_timeout_ms must be less "
                "than the file transfer timeout"
            )

        if self.file_transfer_enabled:

            if self.transport_mode != "ake":
                raise ConfigError(
                    "File transfer requires AKE transport"
                )

            from p2p.tunnel.e2e import (
                MAX_E2E_PLAINTEXT,
            )

            # Reserve space for protocol metadata.
            required_plaintext_size = (
                self.file_chunk_size + 512
            )

            if (
                required_plaintext_size
                > MAX_E2E_PLAINTEXT
            ):
                raise ConfigError(
                    "File chunk exceeds E2E limit"
                )

            # Conservative allowance for nested frames.
            required_frame_payload = (
                self.file_chunk_size + 768
            )

            if (
                required_frame_payload
                > self.max_frame_payload
            ):
                raise ConfigError(
                    "File chunk exceeds frame limit"
                )

    def validate_relay_settings(self) -> None:

        if (
            type(self.relay_selection_strategy) is not str
            or self.relay_selection_strategy
            not in ("random", "rated")
        ):
            raise ValueError(
                "Invalid relay selection strategy"
            )

        alpha = self.relay_profile_ema_alpha

        if (
            type(alpha) not in (int, float)
            or not math.isfinite(alpha)
            or not 0 < alpha <= 1
        ):
            raise ValueError(
                "Invalid relay profile EMA alpha"
            )

        if (
            type(self.relay_profile_max_entries) is not int
            or not 1 <= self.relay_profile_max_entries <= 65536
        ):
            raise ValueError(
                "Invalid relay profile capacity"
            )

        if (
            type(self.relay_profile_ttl_seconds) is not int
            or self.relay_profile_ttl_seconds <= 0
        ):
            raise ValueError(
                "Invalid relay profile TTL"
            )
        if (
            type(self.relay_diversity_mode) is not str
            or self.relay_diversity_mode
            not in ("off", "prefer", "strict")
        ):
            raise ValueError(
                "Invalid relay diversity mode"
            )


    def get_ake_options(self):
        from p2p.crypto.ake import AKEOptions

        if (
            self.ake_max_packet is None
            or self.ake_max_message is None
            or self.ake_handshake_timeout_ms is None
        ):
            raise ConfigError(
                "AKE settings are required"
            )

        return AKEOptions(
            max_packet=self.ake_max_packet,
            max_message=self.ake_max_message,
            handshake_timeout_ms=self.ake_handshake_timeout_ms,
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

    @property
    def tunnel_build_timeout(self) -> float:
        return self.tunnel_build_timeout_ms / 1000

    @property
    def tunnel_ack_timeout(self) -> float:
        return self.tunnel_ack_timeout_ms / 1000

    @property
    def tunnel_health_check_interval(self) -> float:
        return (
            self.tunnel_health_check_interval_ms / 1000
        )