from __future__ import annotations

import asyncio
import logging

from dataclasses import dataclass

from p2p.tunnel.health import TunnelHealthChecker
from p2p.tunnel.models import TunnelState

from p2p.tunnel.storage import (
    LocalTunnelEntry,
    TunnelStorage,
    TunnelRole,
)


logger = logging.getLogger(__name__)


class TunnelMaintenanceError(RuntimeError):
    """Ошибка обслуживания туннелей."""


@dataclass(slots=True)
class TunnelHealthStatus:
    """Результаты проверок конкретного туннеля."""

    entry: LocalTunnelEntry

    successful_checks: int = 0

    failed_checks: int = 0

    consecutive_failures: int = 0


class TunnelMaintenance:
    """Контроль состояния и срока жизни туннелей."""

    def __init__(
        self,
        *,
        storage: TunnelStorage,
        health_checker: TunnelHealthChecker,
        failure_threshold: int = 2,
        max_parallel_checks: int = 3,
    ) -> None:

        if health_checker.storage is not storage:
            raise TunnelMaintenanceError(
                "Health checker storage mismatch"
            )

        if (
            type(failure_threshold) is not int
            or failure_threshold <= 0
        ):
            raise TunnelMaintenanceError(
                "Invalid failure threshold"
            )

        if (
            type(max_parallel_checks) is not int
            or max_parallel_checks <= 0
        ):
            raise TunnelMaintenanceError(
                "Invalid parallel check limit"
            )

        self.storage = storage

        self.health_checker = health_checker

        self.failure_threshold = failure_threshold

        self._statuses: dict[
            bytes,
            TunnelHealthStatus,
        ] = {}

        self._lock = asyncio.Lock()

        self._semaphore = asyncio.Semaphore(
            max_parallel_checks
        )

    def get_status(
        self,
        tunnel_id: bytes,
    ) -> TunnelHealthStatus | None:

        status = self._statuses.get(
            tunnel_id
        )

        if status is None:
            return None

        if (
            self.storage.get(tunnel_id)
            is not status.entry
        ):
            return None

        return status

    def _get_or_create_status(
        self,
        entry: LocalTunnelEntry,
    ) -> TunnelHealthStatus:

        status = self.get_status(
            entry.tunnel_id
        )

        if status is None:

            status = TunnelHealthStatus(
                entry=entry
            )

            self._statuses[
                entry.tunnel_id
            ] = status

        return status

    async def _check_entry(
        self,
        entry: LocalTunnelEntry,
    ) -> None:

        async with self._semaphore:

            if (
                self.storage.get(entry.tunnel_id)
                is not entry
                or not entry.is_active
                or entry.role != TunnelRole.SOURCE
            ):
                return

            accepted = await self.health_checker.check(
                entry.tunnel_id
            )

            # За время сетевого запроса состояние
            # туннеля могло измениться.

            if (
                self.storage.get(entry.tunnel_id)
                is not entry
                or not entry.is_active
            ):
                return

            status = self._get_or_create_status(
                entry
            )

            if accepted:

                status.successful_checks += 1

                status.consecutive_failures = 0

                logger.debug(
                    "event=tunnel_health_check_success "
                    "tunnel_id=%s successful_checks=%d",
                    entry.tunnel_id.hex(),
                    status.successful_checks,
                )

                return

            status.failed_checks += 1

            status.consecutive_failures += 1

            logger.warning(
                "event=tunnel_health_check_failure "
                "tunnel_id=%s failures=%d threshold=%d",
                entry.tunnel_id.hex(),
                status.consecutive_failures,
                self.failure_threshold,
            )

            if (
                status.consecutive_failures
                >= self.failure_threshold
            ):

                entry.state_machine.mark_degraded(
                    "health_check_threshold_reached"
                )

                logger.warning(
                    "event=tunnel_degraded "
                    "tunnel_id=%s destination_node_id=%s "
                    "consecutive_failures=%d",
                    entry.tunnel_id.hex(),
                    entry.tunnel.route.destination_node_id.hex(),
                    status.consecutive_failures,
                )

    def expire_tunnels(
        self,
        now: float | None = None,
    ) -> tuple[bytes, ...]:
        """Обрабатывает истечение TTL всех участников."""

        return self.storage.expire(
            now
        )

    def cleanup_statuses(self) -> int:
        """Удаляет статистику завершённых туннелей."""

        stale = []

        for tunnel_id, status in self._statuses.items():

            entry = self.storage.get(
                tunnel_id
            )

            if (
                entry is not status.entry
                or entry.state in (
                    TunnelState.CLOSING,
                    TunnelState.DEAD,
                )
            ):
                stale.append(
                    tunnel_id
                )

        for tunnel_id in stale:

            del self._statuses[
                tunnel_id
            ]

        return len(stale)

    async def run_once(self) -> None:
        """Выполняет один цикл обслуживания."""

        async with self._lock:

            # Сначала обрабатываем истёкшие туннели.

            self.expire_tunnels()

            entries = tuple(
                entry
                for entry in self.storage.active_entries()
                if entry.role == TunnelRole.SOURCE
            )

            # Проверяем несколько туннелей параллельно.

            async with asyncio.TaskGroup() as group:

                for entry in entries:

                    group.create_task(
                        self._check_entry(entry)
                    )

            # TTL мог истечь во время проверки.

            self.expire_tunnels()

            self.cleanup_statuses()