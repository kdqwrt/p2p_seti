from __future__ import annotations

import logging
import time

from dataclasses import dataclass
from enum import Enum

from p2p.tunnel.models import (
    TUNNEL_ID_SIZE,
    Tunnel,
    TunnelState,
    TunnelValidationError,
    validate_node_id,
)

from p2p.tunnel.state_machine import (
    TunnelStateMachine,
)


logger = logging.getLogger(__name__)


class TunnelStorageError(RuntimeError):
    """Ошибка локального хранилища туннелей."""


class TunnelNotFoundError(TunnelStorageError):
    """Туннель не найден."""


class TunnelConflictError(TunnelStorageError):
    """Конфликт идентификаторов туннелей."""


class TunnelRole(str, Enum):
    """Роль локального узла в туннеле."""

    SOURCE = "SOURCE"
    RELAY = "RELAY"
    DESTINATION = "DESTINATION"


@dataclass(frozen=True, slots=True)
class LocalTunnelEntry:
    """Локальное состояние участника туннеля."""

    local_node_id: bytes
    state_machine: TunnelStateMachine

    def __post_init__(self) -> None:
        validate_node_id(self.local_node_id)

        if not isinstance(
            self.state_machine,
            TunnelStateMachine,
        ):
            raise TunnelStorageError(
                "Invalid tunnel state machine"
            )

        if self.local_node_id not in self.tunnel.route.nodes:
            raise TunnelStorageError(
                "Local node is not part of the tunnel"
            )

    @property
    def tunnel(self) -> Tunnel:
        return self.state_machine.tunnel

    @property
    def tunnel_id(self) -> bytes:
        return self.tunnel.tunnel_id

    @property
    def state(self) -> TunnelState:
        return self.state_machine.state

    @property
    def hop_index(self) -> int:
        return self.tunnel.route.index_of(
            self.local_node_id
        )

    @property
    def role(self) -> TunnelRole:
        if self.hop_index == 0:
            return TunnelRole.SOURCE

        if (
            self.hop_index
            == self.tunnel.route.hop_count
        ):
            return TunnelRole.DESTINATION

        return TunnelRole.RELAY

    @property
    def previous_hop(self) -> bytes | None:
        return self.tunnel.route.previous_hop(
            self.local_node_id
        )

    @property
    def next_hop(self) -> bytes | None:
        return self.tunnel.route.next_hop(
            self.local_node_id
        )

    @property
    def is_active(self) -> bool:
        return self.state_machine.is_active

    def is_expired(
        self,
        now: float | None = None,
    ) -> bool:
        return self.tunnel.is_expired(now)

    def remaining_ttl(
        self,
        now: float | None = None,
    ) -> float:
        return self.tunnel.remaining_ttl(now)

    def incoming_peer(
        self,
        direction: str,
    ) -> bytes | None:
        """Узел, от которого ожидается пакет."""

        if direction == "forward":
            return self.previous_hop

        if direction == "backward":
            return self.next_hop

        raise TunnelStorageError(
            "Invalid tunnel direction"
        )

    def outgoing_peer(
        self,
        direction: str,
    ) -> bytes | None:
        """Узел, которому передаётся пакет."""

        if direction == "forward":
            return self.next_hop

        if direction == "backward":
            return self.previous_hop

        raise TunnelStorageError(
            "Invalid tunnel direction"
        )

    def validate_incoming_peer(
        self,
        peer_node_id: bytes,
        direction: str,
        hop_index: int,
    ) -> None:
        """Проверяет допустимость входящего пакета."""

        if not self.is_active:
            raise TunnelStorageError(
                "Tunnel is not active"
            )

        try:
            validate_node_id(peer_node_id)

        except TunnelValidationError as exc:
            raise TunnelStorageError(
                "Invalid peer NodeID"
            ) from exc

        if type(hop_index) is not int:
            raise TunnelStorageError(
                "hop_index must be an integer"
            )

        if hop_index != self.hop_index:
            raise TunnelStorageError(
                "Invalid local hop_index"
            )

        expected_peer = self.incoming_peer(
            direction
        )

        if expected_peer is None:
            raise TunnelStorageError(
                "Incoming direction is not allowed"
            )

        if peer_node_id != expected_peer:
            raise TunnelStorageError(
                "Unexpected incoming peer"
            )


class TunnelStorage:
    """Хранилище туннелей локального узла."""

    def __init__(
        self,
        local_node_id: bytes,
        max_entries: int = 1024,
    ) -> None:
        validate_node_id(local_node_id)

        if (
            type(max_entries) is not int
            or max_entries <= 0
        ):
            raise TunnelStorageError(
                "max_entries must be a positive integer"
            )

        self._local_node_id = local_node_id
        self._max_entries = max_entries

        self._entries: dict[
            bytes,
            LocalTunnelEntry,
        ] = {}

    @property
    def local_node_id(self) -> bytes:
        return self._local_node_id

    @property
    def max_entries(self) -> int:
        return self._max_entries

    def __len__(self) -> int:
        return len(self._entries)

    @staticmethod
    def _validate_tunnel_id(
        tunnel_id: bytes,
    ) -> None:
        if (
            not isinstance(tunnel_id, bytes)
            or len(tunnel_id) != TUNNEL_ID_SIZE
        ):
            raise TunnelStorageError(
                "TunnelID must contain 16 bytes"
            )

    def add(
        self,
        tunnel: Tunnel,
    ) -> LocalTunnelEntry:
        """Регистрирует новый локальный туннель."""

        if not isinstance(tunnel, Tunnel):
            raise TunnelStorageError(
                "Invalid tunnel"
            )

        if tunnel.tunnel_id in self._entries:
            raise TunnelConflictError(
                "TunnelID already exists"
            )

        if tunnel.state != TunnelState.BUILDING:
            raise TunnelStorageError(
                "New tunnel must be in BUILDING state"
            )

        if tunnel.is_expired():
            raise TunnelStorageError(
                "Cannot register expired tunnel"
            )

        if (
            self._local_node_id
            not in tunnel.route.nodes
        ):
            raise TunnelStorageError(
                "Local node is not part of the tunnel"
            )

        if len(self._entries) >= self._max_entries:
            raise TunnelStorageError(
                "Tunnel storage capacity exceeded"
            )

        entry = LocalTunnelEntry(
            local_node_id=self._local_node_id,
            state_machine=TunnelStateMachine(
                tunnel
            ),
        )

        self._entries[tunnel.tunnel_id] = entry

        logger.info(
            "event=tunnel_registered "
            "tunnel_id=%s local_node_id=%s "
            "role=%s hop_index=%d",
            tunnel.tunnel_id.hex(),
            self._local_node_id.hex(),
            entry.role.value,
            entry.hop_index,
        )

        return entry

    def contains(
        self,
        tunnel_id: bytes,
    ) -> bool:
        self._validate_tunnel_id(tunnel_id)

        return tunnel_id in self._entries

    def get(
        self,
        tunnel_id: bytes,
    ) -> LocalTunnelEntry | None:
        self._validate_tunnel_id(tunnel_id)

        return self._entries.get(tunnel_id)

    def require(
        self,
        tunnel_id: bytes,
    ) -> LocalTunnelEntry:
        entry = self.get(tunnel_id)

        if entry is None:
            raise TunnelNotFoundError(
                "Tunnel not found"
            )

        return entry

    def require_active(
        self,
        tunnel_id: bytes,
    ) -> LocalTunnelEntry:
        entry = self.require(tunnel_id)

        if not entry.is_active:
            raise TunnelStorageError(
                "Tunnel is not active"
            )

        return entry

    def entries(
        self,
        *,
        state: TunnelState | None = None,
        role: TunnelRole | None = None,
    ) -> tuple[LocalTunnelEntry, ...]:
        """Возвращает записи с учётом фильтров."""

        if (
            state is not None
            and not isinstance(state, TunnelState)
        ):
            raise TunnelStorageError(
                "Invalid tunnel state filter"
            )

        if (
            role is not None
            and not isinstance(role, TunnelRole)
        ):
            raise TunnelStorageError(
                "Invalid tunnel role filter"
            )

        result = []

        for entry in self._entries.values():
            if state is not None:
                if entry.state != state:
                    continue

            if role is not None:
                if entry.role != role:
                    continue

            result.append(entry)

        return tuple(result)

    def active_entries(
        self,
    ) -> tuple[LocalTunnelEntry, ...]:
        """Возвращает действующие активные туннели."""

        return tuple(
            entry
            for entry in self._entries.values()
            if entry.is_active
        )

    def active_to(
        self,
        destination_node_id: bytes,
    ) -> tuple[LocalTunnelEntry, ...]:
        """Активные исходящие туннели к получателю."""

        validate_node_id(destination_node_id)

        return tuple(
            entry
            for entry in self._entries.values()
            if (
                entry.is_active
                and entry.role == TunnelRole.SOURCE
                and entry.tunnel.route.destination_node_id
                == destination_node_id
            )
        )

    def expire(
        self,
        now: float | None = None,
    ) -> tuple[bytes, ...]:
        """Обрабатывает истечение TTL."""

        if now is None:
            now = time.time()

        expired_ids = []

        for entry in self._entries.values():
            changed = entry.state_machine.expire(
                now
            )

            if changed:
                expired_ids.append(
                    entry.tunnel_id
                )

                logger.info(
                    "event=tunnel_expired "
                    "tunnel_id=%s state=%s",
                    entry.tunnel_id.hex(),
                    entry.state.value,
                )

        return tuple(expired_ids)

    def remove(
        self,
        tunnel_id: bytes,
    ) -> LocalTunnelEntry:
        """Удаляет только завершённый туннель."""

        entry = self.require(tunnel_id)

        if entry.state != TunnelState.DEAD:
            raise TunnelStorageError(
                "Only DEAD tunnels can be removed"
            )

        del self._entries[tunnel_id]

        logger.info(
            "event=tunnel_removed tunnel_id=%s",
            tunnel_id.hex(),
        )

        return entry

    def cleanup_dead(
        self,
    ) -> tuple[bytes, ...]:
        """Удаляет все завершённые туннели."""

        dead_ids = tuple(
            entry.tunnel_id
            for entry in self._entries.values()
            if entry.state == TunnelState.DEAD
        )

        for tunnel_id in dead_ids:
            self.remove(tunnel_id)

        return dead_ids
