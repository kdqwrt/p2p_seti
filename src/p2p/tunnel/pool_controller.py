from __future__ import annotations

import asyncio
import logging
import time

from dataclasses import dataclass
from typing import Awaitable, Callable

from p2p.tunnel.manager import (
    TunnelManager,
    TunnelBuildError,
)
from p2p.tunnel.pool import (
    TunnelPool,
    TunnelPoolError,
)
from p2p.tunnel.models import Tunnel


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PoolRefillResult:
    destination_node_id: bytes
    created_tunnel_ids: tuple[bytes, ...]
    active_count: int
    target_size: int
    error: str | None = None

    @property
    def created_count(self) -> int:
        return len(self.created_tunnel_ids)

    @property
    def is_ready(self) -> bool:
        return self.active_count >= self.target_size


@dataclass(slots=True)
class PoolRefillStatus:
    attempts: int = 0
    consecutive_failures: int = 0
    next_attempt_at: float = 0.0


class TunnelPoolController:
    """Построение и автоматическое пополнение пула."""

    def __init__(
        self,
        *,
        pool: TunnelPool,
        manager: TunnelManager,
        establish_e2e: Callable[[bytes], Awaitable],
        close_tunnel: Callable[..., Awaitable[bool]],
        retry_interval: float = 5.0,
        max_retry_interval: float = 60.0,
    ) -> None:

        if pool.storage is not manager.storage:
            raise TunnelPoolError(
                "Pool and manager must share storage"
            )

        if not callable(establish_e2e):
            raise TunnelPoolError(
                "Invalid E2E callback"
            )

        if not callable(close_tunnel):
            raise TunnelPoolError(
                "Invalid close callback"
            )

        if retry_interval <= 0:
            raise TunnelPoolError(
                "Retry interval must be positive"
            )

        if max_retry_interval < retry_interval:
            raise TunnelPoolError(
                "Invalid maximum retry interval"
            )

        self.pool = pool
        self.manager = manager
        self.establish_e2e = establish_e2e
        self.close_tunnel = close_tunnel

        self.retry_interval = retry_interval
        self.max_retry_interval = max_retry_interval

        self._running: set[bytes] = set()

        self._statuses: dict[
            bytes, PoolRefillStatus
        ] = {}

    def is_refilling(
        self,
        destination_node_id: bytes,
    ) -> bool:

        return destination_node_id in self._running

    def get_refill_status(
        self,
        destination_node_id: bytes,
    ) -> PoolRefillStatus | None:

        return self._statuses.get(
            destination_node_id
        )

    def can_refill(
        self,
        destination_node_id: bytes,
    ) -> bool:

        if not self.pool.is_registered(
            destination_node_id
        ):
            return False

        if self.is_refilling(destination_node_id):
            return False

        status = self.pool.get_status(
            destination_node_id
        )

        if status.is_ready:
            return False

        refill_status = self._statuses.get(
            destination_node_id
        )

        if refill_status is None:
            return True

        return (
            time.monotonic()
            >= refill_status.next_attempt_at
        )

    def _record_success(
        self,
        destination_node_id: bytes,
    ) -> None:

        status = self._statuses.setdefault(
            destination_node_id,
            PoolRefillStatus(),
        )

        status.consecutive_failures = 0
        status.next_attempt_at = 0.0

    def _record_failure(
        self,
        destination_node_id: bytes,
    ) -> None:

        status = self._statuses.setdefault(
            destination_node_id,
            PoolRefillStatus(),
        )

        status.consecutive_failures += 1

        exponent = min(
            status.consecutive_failures - 1,
            20,
        )

        delay = min(
            self.retry_interval * (2 ** exponent),
            self.max_retry_interval,
        )

        status.next_attempt_at = (
            time.monotonic() + delay
        )

        logger.warning(
            "event=tunnel_pool_retry_scheduled "
            "destination=%s failures=%d delay=%.2f",
            destination_node_id.hex(),
            status.consecutive_failures,
            delay,
        )

    async def _build_tunnel(
        self,
        destination_node_id: bytes,
    ) -> Tunnel:

        used_relays = self.pool.get_used_relay_ids(
            destination_node_id
        )

        if used_relays:

            try:
                return await self.manager.build_tunnel(
                    destination_node_id,
                    excluded_node_ids=used_relays,
                )

            except TunnelBuildError as exc:

                if exc.code not in {
                    "ROUTE_SELECTION_FAILED",
                    "ROUTE_TIMEOUT",
                }:
                    raise

                logger.info(
                    "event=tunnel_pool_shared_relays_allowed "
                    "destination=%s excluded_count=%d",
                    destination_node_id.hex(),
                    len(used_relays),
                )

        # Если полностью независимый маршрут
        # недоступен, разрешаем пересечение маршрутов.
        return await self.manager.build_tunnel(
            destination_node_id
        )

    async def _discard_tunnel(
        self,
        tunnel: Tunnel,
    ) -> None:

        try:
            await self.close_tunnel(
                tunnel.tunnel_id,
                reason="pool_build_aborted",
            )

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            logger.warning(
                "event=tunnel_pool_cleanup_failed "
                "tunnel_id=%s error_type=%s",
                tunnel.tunnel_id.hex(),
                type(exc).__name__,
            )

        finally:
            self.pool.cleanup()

    async def _build_secure_tunnel(
        self,
        destination_node_id: bytes,
    ) -> Tunnel:

        tunnel = await self._build_tunnel(
            destination_node_id
        )

        completed = False

        try:
            entry = self.pool.storage.require(
                tunnel.tunnel_id
            )

            if not entry.is_active:
                raise TunnelPoolError(
                    "Built tunnel is not active"
                )

            if (
                tunnel.route.destination_node_id
                != destination_node_id
            ):
                raise TunnelPoolError(
                    "Unexpected tunnel destination"
                )

            if not self.pool.is_registered(
                destination_node_id
            ):
                raise TunnelPoolError(
                    "Destination was unregistered"
                )

            remaining = entry.remaining_ttl()

            if remaining <= 0:
                raise TunnelPoolError(
                    "Tunnel expired before E2E"
                )

            await asyncio.wait_for(
                self.establish_e2e(
                    tunnel.tunnel_id
                ),
                timeout=remaining,
            )

            current = self.pool.storage.get(
                tunnel.tunnel_id
            )

            if current is not entry:
                raise TunnelPoolError(
                    "Tunnel entry changed"
                )

            if not entry.is_active:
                raise TunnelPoolError(
                    "Tunnel became inactive"
                )

            if self.pool.check_e2e(
                tunnel.tunnel_id
            ) is not True:
                raise TunnelPoolError(
                    "E2E session was not established"
                )

            if not self.pool.is_registered(
                destination_node_id
            ):
                raise TunnelPoolError(
                    "Destination was unregistered"
                )

            completed = True

            logger.info(
                "event=tunnel_pool_secure_tunnel_created "
                "destination=%s tunnel_id=%s",
                destination_node_id.hex(),
                tunnel.tunnel_id.hex(),
            )

            return tunnel

        finally:

            if not completed:
                await self._discard_tunnel(
                    tunnel
                )

    async def refill(
        self,
        destination_node_id: bytes,
    ) -> PoolRefillResult:
        """Пополняет пул до целевого размера."""

        if not self.pool.is_registered(
            destination_node_id
        ):
            raise TunnelPoolError(
                "Destination is not registered"
            )

        if destination_node_id in self._running:
            raise TunnelPoolError(
                "Pool refill is already running"
            )

        initial = self.pool.get_status(
            destination_node_id
        )

        if initial.is_ready:

            self._record_success(
                destination_node_id
            )

            return PoolRefillResult(
                destination_node_id=destination_node_id,
                created_tunnel_ids=(),
                active_count=initial.active_count,
                target_size=self.pool.target_size,
            )

        if not self.can_refill(
            destination_node_id
        ):
            raise TunnelPoolError(
                "Pool refill is waiting for retry"
            )

        self._running.add(destination_node_id)

        status = self._statuses.setdefault(
            destination_node_id,
            PoolRefillStatus(),
        )

        status.attempts += 1

        created: list[bytes] = []
        error: str | None = None

        logger.info(
            "event=tunnel_pool_refill_started "
            "destination=%s missing=%d attempt=%d",
            destination_node_id.hex(),
            initial.missing_count,
            status.attempts,
        )

        try:

            # Ограничиваем число построений
            # за один цикл обслуживания.
            for _ in range(initial.missing_count):

                if not self.pool.is_registered(
                    destination_node_id
                ):
                    break

                current = self.pool.get_status(
                    destination_node_id
                )

                if current.is_ready:
                    break

                try:

                    tunnel = (
                        await self._build_secure_tunnel(
                            destination_node_id
                        )
                    )

                    created.append(
                        tunnel.tunnel_id
                    )

                except asyncio.CancelledError:
                    raise

                except Exception as exc:

                    error = (
                        f"{type(exc).__name__}: {exc}"
                    )

                    self._record_failure(
                        destination_node_id
                    )

                    logger.warning(
                        "event=tunnel_pool_refill_failed "
                        "destination=%s error_type=%s",
                        destination_node_id.hex(),
                        type(exc).__name__,
                    )

                    break

            active_count = len(
                self.pool.get_active_tunnel_ids(
                    destination_node_id
                )
            )

            if active_count >= self.pool.target_size:

                self._record_success(
                    destination_node_id
                )

            elif error is None:

                # Не допускаем непрерывного запуска
                # при неполном пополнении.
                status.next_attempt_at = (
                    time.monotonic()
                    + self.retry_interval
                )

            result = PoolRefillResult(
                destination_node_id=destination_node_id,
                created_tunnel_ids=tuple(created),
                active_count=active_count,
                target_size=self.pool.target_size,
                error=error,
            )

            logger.info(
                "event=tunnel_pool_refill_completed "
                "destination=%s created=%d "
                "active=%d target=%d ready=%s",
                destination_node_id.hex(),
                result.created_count,
                result.active_count,
                result.target_size,
                result.is_ready,
            )

            return result

        finally:
            self._running.discard(
                destination_node_id
            )

            self.pool.cleanup()

    def cleanup(self) -> None:
        """Удаляет статусы незарегистрированных пулов."""

        for destination_node_id in tuple(
            self._statuses
        ):

            if destination_node_id in self._running:
                continue

            if not self.pool.is_registered(
                destination_node_id
            ):
                self._statuses.pop(
                    destination_node_id,
                    None,
                )

        self.pool.cleanup()