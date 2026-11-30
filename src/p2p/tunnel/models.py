from __future__ import annotations

import math
import secrets
import time
from dataclasses import dataclass, field
from enum import Enum


NODE_ID_SIZE = 32
TUNNEL_ID_SIZE = 16

MIN_RELAY_COUNT = 3
DEFAULT_MAX_HOPS = 8
DEFAULT_TUNNEL_TTL = 300


class TunnelValidationError(ValueError):
    """Ошибка валидации туннеля."""


class TunnelState(str, Enum):
    """Состояния жизненного цикла туннеля."""

    BUILDING = "BUILDING"
    ACTIVE = "ACTIVE"
    DEGRADED = "DEGRADED"
    CLOSING = "CLOSING"
    DEAD = "DEAD"


def generate_tunnel_id() -> bytes:
    """Создаёт случайный 128-битный идентификатор."""

    return secrets.token_bytes(TUNNEL_ID_SIZE)


def validate_node_id(node_id: bytes) -> None:
    """Проверяет формат идентификатора узла."""

    if not isinstance(node_id, bytes):
        raise TunnelValidationError(
            "NodeID must be bytes"
        )

    if len(node_id) != NODE_ID_SIZE:
        raise TunnelValidationError(
            "NodeID must contain 32 bytes"
        )


@dataclass(frozen=True, slots=True)
class TunnelRoute:
    """Неизменяемый маршрут туннеля."""

    source_node_id: bytes
    relay_node_ids: tuple[bytes, ...]
    destination_node_id: bytes
    max_hops: int = DEFAULT_MAX_HOPS

    def __post_init__(self) -> None:
        if not isinstance(self.relay_node_ids, tuple):
            raise TunnelValidationError(
                "Relay nodes must be a tuple"
            )

        if type(self.max_hops) is not int:
            raise TunnelValidationError(
                "max_hops must be an integer"
            )

        if self.max_hops < MIN_RELAY_COUNT + 1:
            raise TunnelValidationError(
                "max_hops is too small"
            )

        for node_id in self.nodes:
            validate_node_id(node_id)

        if self.relay_count < MIN_RELAY_COUNT:
            raise TunnelValidationError(
                "At least three relay nodes are required"
            )

        if len(set(self.nodes)) != len(self.nodes):
            raise TunnelValidationError(
                "Route contains duplicate nodes or loops"
            )

        if self.hop_count > self.max_hops:
            raise TunnelValidationError(
                "Route exceeds max_hops"
            )

    @property
    def nodes(self) -> tuple[bytes, ...]:
        """Полная последовательность узлов."""

        return (
            self.source_node_id,
            *self.relay_node_ids,
            self.destination_node_id,
        )

    @property
    def relay_count(self) -> int:
        return len(self.relay_node_ids)

    @property
    def hop_count(self) -> int:
        return len(self.nodes) - 1

    def index_of(self, node_id: bytes) -> int:
        """Возвращает позицию узла в маршруте."""

        try:
            return self.nodes.index(node_id)
        except ValueError as exc:
            raise TunnelValidationError(
                "Node is not part of the route"
            ) from exc

    def next_hop(self, node_id: bytes) -> bytes | None:
        """Следующий узел по направлению доставки."""

        index = self.index_of(node_id)

        if index == len(self.nodes) - 1:
            return None

        return self.nodes[index + 1]

    def previous_hop(
        self,
        node_id: bytes,
    ) -> bytes | None:
        """Предыдущий узел маршрута."""

        index = self.index_of(node_id)

        if index == 0:
            return None

        return self.nodes[index - 1]


@dataclass(frozen=True, slots=True)
class Tunnel:
    """Модель многопереходного туннеля."""

    route: TunnelRoute

    tunnel_id: bytes = field(
        default_factory=generate_tunnel_id
    )

    ttl_seconds: int = DEFAULT_TUNNEL_TTL

    created_at: float = field(
        default_factory=time.time
    )

    state: TunnelState = TunnelState.BUILDING

    def __post_init__(self) -> None:
        if not isinstance(self.route, TunnelRoute):
            raise TunnelValidationError(
                "Invalid tunnel route"
            )

        if (
            not isinstance(self.tunnel_id, bytes)
            or len(self.tunnel_id) != TUNNEL_ID_SIZE
        ):
            raise TunnelValidationError(
                "TunnelID must contain 16 bytes"
            )

        if (
            type(self.ttl_seconds) is not int
            or self.ttl_seconds <= 0
        ):
            raise TunnelValidationError(
                "TTL must be a positive integer"
            )

        if (
            isinstance(self.created_at, bool)
            or not isinstance(
                self.created_at, (int, float)
            )
            or not math.isfinite(self.created_at)
            or self.created_at < 0
        ):
            raise TunnelValidationError(
                "Invalid creation timestamp"
            )

        if not isinstance(self.state, TunnelState):
            raise TunnelValidationError(
                "Invalid tunnel state"
            )

    @property
    def expires_at(self) -> float:
        """Время окончания действия туннеля."""

        return self.created_at + self.ttl_seconds

    def is_expired(
        self,
        now: float | None = None,
    ) -> bool:
        """Проверяет истечение TTL."""

        if now is None:
            now = time.time()

        return now >= self.expires_at

    def remaining_ttl(
        self,
        now: float | None = None,
    ) -> float:
        """Оставшееся время действия туннеля."""

        if now is None:
            now = time.time()

        return max(0.0, self.expires_at - now)
