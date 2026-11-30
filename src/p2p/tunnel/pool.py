from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Callable

from p2p.tunnel.storage import (
    LocalTunnelEntry,
    TunnelStorage,
    TunnelRole,
)


logger = logging.getLogger(__name__)


class TunnelPoolError(RuntimeError):
    """Ошибка управления пулом туннелей."""


@dataclass(frozen=True, slots=True)
class TunnelPoolStatus:
    destination_node_id: bytes
    target_size: int
    active_tunnel_ids: tuple[bytes, ...]
    primary_tunnel_id: bytes | None

    @property
    def active_count(self) -> int:
        return len(self.active_tunnel_ids)

    @property
    def missing_count(self) -> int:
        return max(
            0,
            self.target_size - self.active_count,
        )

    @property
    def is_ready(self) -> bool:
        return self.active_count >= self.target_size

    @property
    def is_available(self) -> bool:
        return self.active_count > 0

    @property
    def standby_tunnel_ids(self) -> tuple[bytes, ...]:
        return tuple(
            tunnel_id
            for tunnel_id in self.active_tunnel_ids
            if tunnel_id != self.primary_tunnel_id
        )


class TunnelPool:
    """Управляет защищёнными туннелями до получателей."""

    def __init__(
        self,
        *,
        storage: TunnelStorage,
        check_e2e: Callable[[bytes], bool],
        target_size: int = 3,
    ) -> None:

        if type(target_size) is not int or target_size < 3:
            raise TunnelPoolError(
                "Tunnel pool requires at least three tunnels"
            )

        if not callable(check_e2e):
            raise TunnelPoolError(
                "E2E checker must be callable"
            )

        self.storage = storage
        self.check_e2e = check_e2e
        self.target_size = target_size

        self._destinations: set[bytes] = set()
        self._primary: dict[bytes, bytes] = {}

    def _validate_destination(
        self,
        destination_node_id: bytes,
    ) -> None:

        if (
            not isinstance(destination_node_id, bytes)
            or len(destination_node_id) != 32
        ):
            raise TunnelPoolError(
                "Destination NodeID must be 32 bytes"
            )

        if destination_node_id == self.storage.local_node_id:
            raise TunnelPoolError(
                "Cannot create a pool to local node"
            )

    def register(
        self,
        destination_node_id: bytes,
    ) -> bool:
        """Регистрирует получателя для обслуживания пула."""

        self._validate_destination(
            destination_node_id
        )

        if destination_node_id in self._destinations:
            return False

        self._destinations.add(destination_node_id)

        logger.info(
            "event=tunnel_pool_registered "
            "destination=%s target_size=%d",
            destination_node_id.hex(),
            self.target_size,
        )

        return True

    def unregister(
        self,
        destination_node_id: bytes,
    ) -> bool:
        """Прекращает управление пулом получателя."""

        self._validate_destination(
            destination_node_id
        )

        if destination_node_id not in self._destinations:
            return False

        self._destinations.remove(
            destination_node_id
        )

        self._primary.pop(
            destination_node_id,
            None,
        )

        logger.info(
            "event=tunnel_pool_unregistered "
            "destination=%s",
            destination_node_id.hex(),
        )

        return True

    def is_registered(
        self,
        destination_node_id: bytes,
    ) -> bool:

        self._validate_destination(
            destination_node_id
        )

        return destination_node_id in self._destinations

    @property
    def destinations(self) -> tuple[bytes, ...]:

        return tuple(
            sorted(self._destinations)
        )

    def _is_usable(
        self,
        entry: LocalTunnelEntry,
        destination_node_id: bytes,
    ) -> bool:

        if entry.role != TunnelRole.SOURCE:
            return False

        if not entry.is_active:
            return False

        if entry.is_expired():
            return False

        if (
            entry.tunnel.route.destination_node_id
            != destination_node_id
        ):
            return False

        return self.check_e2e(
            entry.tunnel_id
        ) is True

    def get_active_entries(
        self,
        destination_node_id: bytes,
    ) -> tuple[LocalTunnelEntry, ...]:
        """Возвращает пригодные для передачи туннели."""

        self._validate_destination(
            destination_node_id
        )

        entries = [
            entry
            for entry in self.storage.active_entries()
            if self._is_usable(
                entry,
                destination_node_id,
            )
        ]

        # Предпочитаем туннели с большим остатком TTL.
        # TunnelID обеспечивает однозначный порядок.
        entries.sort(
            key=lambda entry: (
                -entry.tunnel.expires_at,
                entry.tunnel_id,
            )
        )

        return tuple(entries)

    def get_active_tunnel_ids(
        self,
        destination_node_id: bytes,
    ) -> tuple[bytes, ...]:

        return tuple(
            entry.tunnel_id
            for entry in self.get_active_entries(
                destination_node_id
            )
        )

    def select_tunnel(
        self,
        destination_node_id: bytes,
        *,
        excluded_tunnel_ids: set[bytes] | None = None,
    ) -> bytes | None:
        """Выбирает основной или резервный туннель."""

        self._validate_destination(
            destination_node_id
        )

        if destination_node_id not in self._destinations:
            raise TunnelPoolError(
                "Destination is not registered"
            )

        excluded = (
            set(excluded_tunnel_ids)
            if excluded_tunnel_ids is not None
            else set()
        )

        active_ids = self.get_active_tunnel_ids(
            destination_node_id
        )

        candidates = tuple(
            tunnel_id
            for tunnel_id in active_ids
            if tunnel_id not in excluded
        )

        previous = self._primary.get(
            destination_node_id
        )

        if not candidates:

            # Не сбрасываем рабочий основной туннель,
            # если он лишь временно исключён вызывающим кодом.
            if previous not in active_ids:
                self._primary.pop(
                    destination_node_id,
                    None,
                )

            return None

        # Сохраняем текущий основной туннель,
        # пока он остаётся пригодным.
        if previous in candidates:
            return previous

        selected = candidates[0]

        self._primary[
            destination_node_id
        ] = selected

        logger.info(
            "event=tunnel_pool_primary_selected "
            "destination=%s old_tunnel_id=%s "
            "new_tunnel_id=%s active_count=%d",
            destination_node_id.hex(),
            previous.hex() if previous else "-",
            selected.hex(),
            len(active_ids),
        )

        return selected

    def get_status(
        self,
        destination_node_id: bytes,
    ) -> TunnelPoolStatus:
        """Возвращает актуальное состояние пула."""

        self._validate_destination(
            destination_node_id
        )

        if destination_node_id not in self._destinations:
            raise TunnelPoolError(
                "Destination is not registered"
            )

        primary = self.select_tunnel(
            destination_node_id
        )

        active_ids = self.get_active_tunnel_ids(
            destination_node_id
        )

        return TunnelPoolStatus(
            destination_node_id=destination_node_id,
            target_size=self.target_size,
            active_tunnel_ids=active_ids,
            primary_tunnel_id=primary,
        )

    def get_used_relay_ids(
        self,
        destination_node_id: bytes,
    ) -> set[bytes]:
        """Возвращает ретрансляторы рабочих туннелей."""

        relay_ids: set[bytes] = set()

        for entry in self.get_active_entries(
            destination_node_id
        ):
            relay_ids.update(
                entry.tunnel.route.relay_node_ids
            )

        return relay_ids

    def cleanup(self) -> None:
        """Удаляет ссылки на непригодные основные туннели."""

        for destination_node_id in tuple(
            self._primary
        ):

            active_ids = self.get_active_tunnel_ids(
                destination_node_id
            )

            primary = self._primary[
                destination_node_id
            ]

            if primary not in active_ids:

                self._primary.pop(
                    destination_node_id,
                    None,
                )

                logger.info(
                    "event=tunnel_pool_primary_removed "
                    "destination=%s tunnel_id=%s",
                    destination_node_id.hex(),
                    primary.hex(),
                )