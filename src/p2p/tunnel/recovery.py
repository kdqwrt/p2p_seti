from __future__ import annotations

import asyncio
import logging
import math

from dataclasses import dataclass

from p2p.protocol.contact import Contact
from p2p.protocol.payload_codec import PayloadError
from p2p.transport.connection import RpcError
from p2p.tunnel.route_selector import (
    SelectedRoute,
    PingCallback,
)
from p2p.tunnel.manager import (
    TunnelManager,
    TunnelManagerError,
)

from p2p.tunnel.models import (
    Tunnel,
    TunnelState,
)

from p2p.tunnel.storage import (
    TunnelStorage,
    LocalTunnelEntry,
    TunnelRole,
)

import time
from collections.abc import Awaitable, Callable

from p2p.tunnel.e2e import E2EError, E2ESession
from p2p.tunnel.data_plane import TunnelDataError

logger = logging.getLogger(__name__)

EstablishE2ECallback = Callable[
    [bytes],
    Awaitable[E2ESession],
]

CheckE2ECallback = Callable[
    [bytes],
    bool,
]

CloseTunnelCallback = Callable[
    [bytes],
    Awaitable[bool],
]

class TunnelRecoveryError(RuntimeError):
    """Ошибка восстановления туннеля."""


@dataclass(frozen=True, slots=True)
class RouteDiagnosis:
    """Результат проверки участников маршрута."""

    available_relays: tuple[bytes, ...]
    unavailable_relays: tuple[bytes, ...]
    destination_available: bool

    @property
    def all_available(self) -> bool:
        return (
            not self.unavailable_relays
            and self.destination_available
        )

    @property
    def excluded_node_ids(self) -> set[bytes]:
        return set(self.unavailable_relays)


class RouteFailureDetector:
    """Определяет недоступных участников маршрута."""

    def __init__(
        self,
        *,
        ping: PingCallback,
        timeout: float = 5.0,
        alpha: int = 3,
    ) -> None:

        if not callable(ping):
            raise ValueError("Invalid ping callback")

        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("Invalid diagnosis timeout")

        if type(alpha) is not int or alpha <= 0:
            raise ValueError("Invalid alpha")

        self.ping = ping
        self.timeout = timeout
        self.alpha = alpha

    async def _check_contact(
        self,
        contact: Contact,
    ) -> bool:

        try:
            result = await asyncio.wait_for(
                self.ping(contact),
                timeout=self.timeout,
            )

            available = result is True

        except asyncio.CancelledError:
            raise

        except (
            TimeoutError,
            OSError,
            RpcError,
            PayloadError,
            ValueError,
        ):
            available = False

        logger.info(
            "event=tunnel_recovery_peer_checked "
            "node_id=%s available=%s",
            contact.node_id.hex(),
            available,
        )

        return available

    async def diagnose(
        self,
        selected: SelectedRoute,
    ) -> RouteDiagnosis:

        if not isinstance(selected, SelectedRoute):
            raise TunnelRecoveryError(
                "Invalid selected route"
            )

        semaphore = asyncio.Semaphore(self.alpha)

        async def check(
            contact: Contact,
        ) -> bool:

            async with semaphore:
                return await self._check_contact(
                    contact
                )

        contacts = (
            *selected.relays,
            selected.destination,
        )

        results = await asyncio.gather(
            *(check(contact) for contact in contacts)
        )

        available_relays = tuple(
            contact.node_id
            for contact, available in zip(
                selected.relays,
                results[:-1],
            )
            if available
        )

        unavailable_relays = tuple(
            contact.node_id
            for contact, available in zip(
                selected.relays,
                results[:-1],
            )
            if not available
        )

        diagnosis = RouteDiagnosis(
            available_relays=available_relays,
            unavailable_relays=unavailable_relays,
            destination_available=results[-1],
        )

        logger.info(
            "event=tunnel_route_diagnosed "
            "destination=%s "
            "available_relays=%d "
            "unavailable_relays=%d "
            "destination_available=%s",
            selected.destination.node_id.hex(),
            len(available_relays),
            len(unavailable_relays),
            diagnosis.destination_available,
        )

        return diagnosis


@dataclass(frozen=True, slots=True)
class TunnelRecoveryResult:
    """Результат одной попытки восстановления."""

    old_tunnel_id: bytes

    new_tunnel: Tunnel

    diagnosis: RouteDiagnosis

    @property
    def new_tunnel_id(self) -> bytes:
        return self.new_tunnel.tunnel_id


@dataclass(slots=True)
class RecoveryAttemptStatus:
    """Состояние попыток восстановления."""

    attempts: int = 0

    failures: int = 0

    next_attempt_at: float = 0.0

    exhausted: bool = False

    replacement_id: bytes | None = None

class TunnelRecovery:
    """Перестроение деградировавших туннелей."""

    def __init__(
            self,
            *,
            storage: TunnelStorage,
            manager: TunnelManager,
            detector: RouteFailureDetector,
            establish_e2e: EstablishE2ECallback | None = None,
            check_e2e: CheckE2ECallback | None = None,
            close_tunnel: CloseTunnelCallback | None = None,
    ) -> None:

        if manager.storage is not storage:
            raise TunnelRecoveryError(
                "Tunnel manager storage mismatch"
            )

        callbacks = (
            establish_e2e,
            check_e2e,
            close_tunnel,
        )

        if any(callback is not None for callback in callbacks):

            if not all(
                    callable(callback)
                    for callback in callbacks
            ):
                raise TunnelRecoveryError(
                    "All E2E recovery callbacks are required"
                )

        self.storage = storage
        self.manager = manager
        self.detector = detector

        self.establish_e2e = establish_e2e
        self.check_e2e = check_e2e
        self.close_tunnel = close_tunnel

        self._recovering: set[bytes] = set()

    def is_recovering(
        self,
        tunnel_id: bytes,
    ) -> bool:

        return tunnel_id in self._recovering

    def _require_degraded(
        self,
        tunnel_id: bytes,
    ) -> LocalTunnelEntry:

        entry = self.storage.get(
            tunnel_id
        )

        if entry is None:
            raise TunnelRecoveryError(
                "Tunnel not found"
            )

        if entry.role != TunnelRole.SOURCE:
            raise TunnelRecoveryError(
                "Only source can recover tunnel"
            )

        if entry.state != TunnelState.DEGRADED:
            raise TunnelRecoveryError(
                "Tunnel is not degraded"
            )

        if entry.is_expired():
            raise TunnelRecoveryError(
                "Tunnel has expired"
            )

        return entry

    def _check_original(
        self,
        entry: LocalTunnelEntry,
    ) -> None:

        current = self._require_degraded(
            entry.tunnel_id
        )

        if current is not entry:
            raise TunnelRecoveryError(
                "Original tunnel was replaced"
            )

    def _validate_replacement(
        self,
        original: LocalTunnelEntry,
        replacement: Tunnel,
        diagnosis: RouteDiagnosis,
    ) -> None:

        if replacement.tunnel_id == original.tunnel_id:
            raise TunnelRecoveryError(
                "Replacement must have a new TunnelID"
            )

        old_route = original.tunnel.route

        new_route = replacement.route

        if (
            new_route.source_node_id
            != old_route.source_node_id
        ):
            raise TunnelRecoveryError(
                "Replacement source mismatch"
            )

        if (
            new_route.destination_node_id
            != old_route.destination_node_id
        ):
            raise TunnelRecoveryError(
                "Replacement destination mismatch"
            )

        if (
            set(new_route.relay_node_ids)
            & diagnosis.excluded_node_ids
        ):
            raise TunnelRecoveryError(
                "Replacement contains unavailable relay"
            )

        if new_route.relay_count < 3:
            raise TunnelRecoveryError(
                "Insufficient replacement relays"
            )

        entry = self.storage.get(
            replacement.tunnel_id
        )

        if (
            entry is None
            or entry.role != TunnelRole.SOURCE
            or not entry.is_active
            or entry.tunnel.route != replacement.route
        ):
            raise TunnelRecoveryError(
                "Replacement tunnel is not active"
            )

    def _discard_replacement(
        self,
        tunnel: Tunnel,
        original_id: bytes,
    ) -> None:

        if tunnel.tunnel_id == original_id:
            return

        entry = self.storage.get(
            tunnel.tunnel_id
        )

        if (
            entry is None
            or entry.role != TunnelRole.SOURCE
            or entry.tunnel.route != tunnel.route
        ):
            return

        machine = entry.state_machine

        if entry.state in (
            TunnelState.BUILDING,
            TunnelState.ACTIVE,
            TunnelState.DEGRADED,
        ):
            machine.begin_close(
                "recovery_aborted"
            )

        if entry.state == TunnelState.CLOSING:

            machine.finish_close(
                "recovery_aborted"
            )

        if entry.state == TunnelState.DEAD:

            self.storage.remove(
                tunnel.tunnel_id
            )

        self.manager.cleanup_routes()

    async def _abort_replacement(
            self,
            replacement: Tunnel,
            original_id: bytes,
    ) -> None:
        """Закрывает неудачно восстановленный туннель."""

        if replacement.tunnel_id == original_id:
            return

        entry = self.storage.get(
            replacement.tunnel_id
        )

        if (
                entry is None
                or entry.role != TunnelRole.SOURCE
                or entry.tunnel.route != replacement.route
        ):
            return

        try:

            if self.close_tunnel is not None:
                remote_confirmed = await self.close_tunnel(
                    replacement.tunnel_id
                )

                logger.info(
                    "event=tunnel_recovery_replacement_closed "
                    "tunnel_id=%s remote_confirmed=%s",
                    replacement.tunnel_id.hex(),
                    remote_confirmed is True,
                )

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            logger.warning(
                "event=tunnel_recovery_close_failed "
                "tunnel_id=%s error_type=%s",
                replacement.tunnel_id.hex(),
                type(exc).__name__,
            )

        finally:

            self._discard_replacement(
                replacement,
                original_id,
            )

    async def _establish_replacement_e2e(
            self,
            replacement: Tunnel,
    ) -> None:
        """Устанавливает новую сквозную сессию."""

        if self.establish_e2e is None:
            return

        tunnel_id = replacement.tunnel_id

        entry = self.storage.get(tunnel_id)

        if (
                entry is None
                or entry.role != TunnelRole.SOURCE
                or not entry.is_active
        ):
            raise TunnelRecoveryError(
                "Replacement tunnel is not active"
            )

        if self.check_e2e(tunnel_id):
            raise TunnelRecoveryError(
                "Replacement already has an E2E session"
            )

        logger.info(
            "event=tunnel_recovery_e2e_started "
            "tunnel_id=%s",
            tunnel_id.hex(),
        )

        try:

            async with asyncio.timeout(
                    entry.remaining_ttl()
            ):
                session = await self.establish_e2e(
                    tunnel_id
                )

            current = self.storage.get(tunnel_id)

            if (
                    current is not entry
                    or not entry.is_active
            ):
                raise TunnelRecoveryError(
                    "Replacement became inactive"
                )

            if not isinstance(session, E2ESession):
                raise TunnelRecoveryError(
                    "Invalid replacement E2E session"
                )

            if session.tunnel_id != tunnel_id:
                raise TunnelRecoveryError(
                    "Replacement E2E TunnelID mismatch"
                )

            if session.closed:
                raise TunnelRecoveryError(
                    "Replacement E2E session is closed"
                )

            if not self.check_e2e(tunnel_id):
                raise TunnelRecoveryError(
                    "Replacement E2E session is not established"
                )

        except asyncio.CancelledError:
            raise


        except (
                TimeoutError,
                OSError,
                RpcError,
                PayloadError,
                E2EError,
                TunnelDataError,
        ) as exc:

            logger.warning(
                "event=tunnel_recovery_e2e_failed "
                "tunnel_id=%s error_type=%s",
                tunnel_id.hex(),
                type(exc).__name__,
            )

            raise TunnelRecoveryError(
                "Replacement E2E establishment failed"
            ) from exc

        logger.info(
            "event=tunnel_recovery_e2e_established "
            "tunnel_id=%s",
            tunnel_id.hex(),
        )

    async def recover_once(
        self,
        tunnel_id: bytes,
    ) -> TunnelRecoveryResult:
        """Выполняет одну попытку перестроения."""

        if self.is_recovering(tunnel_id):
            raise TunnelRecoveryError(
                "Recovery already in progress"
            )

        original = self._require_degraded(
            tunnel_id
        )

        self._recovering.add(
            tunnel_id
        )

        replacement = None

        completed = False

        try:

            selected = self.manager.get_selected_route(
                tunnel_id
            )

            if selected is None:
                raise TunnelRecoveryError(
                    "Original route not found"
                )

            if selected.route != original.tunnel.route:
                raise TunnelRecoveryError(
                    "Original route mismatch"
                )

            logger.info(
                "event=tunnel_recovery_started "
                "old_tunnel_id=%s destination=%s",
                tunnel_id.hex(),
                selected.destination.node_id.hex(),
            )

            diagnosis = await self.detector.diagnose(
                selected
            )

            self._check_original(
                original
            )

            if not diagnosis.destination_available:
                raise TunnelRecoveryError(
                    "Destination unavailable"
                )

            replacement = await self.manager.build_tunnel(
                original.tunnel.route.destination_node_id,
                excluded_node_ids=(
                    diagnosis.excluded_node_ids
                ),
            )

            self._check_original(
                original
            )

            self._validate_replacement(
                original,
                replacement,
                diagnosis,
            )

            await self._establish_replacement_e2e(
                replacement
            )

            self._check_original(
                original
            )

            self._validate_replacement(
                original,
                replacement,
                diagnosis,
            )

            result = TunnelRecoveryResult(
                old_tunnel_id=tunnel_id,
                new_tunnel=replacement,
                diagnosis=diagnosis,
            )

            logger.info(
                "event=tunnel_replacement_built "
                "old_tunnel_id=%s "
                "new_tunnel_id=%s "
                "relay_count=%d",
                tunnel_id.hex(),
                replacement.tunnel_id.hex(),
                replacement.route.relay_count,
            )

            completed = True

            return result

        except asyncio.CancelledError:

            logger.info(
                "event=tunnel_recovery_cancelled "
                "old_tunnel_id=%s",
                tunnel_id.hex(),
            )

            raise

        except TunnelManagerError as exc:

            logger.warning(
                "event=tunnel_recovery_build_failed "
                "old_tunnel_id=%s error=%s",
                tunnel_id.hex(),
                str(exc),
            )

            raise TunnelRecoveryError(
                "Replacement tunnel build failed"
            ) from exc

        except TunnelRecoveryError as exc:

            logger.warning(
                "event=tunnel_recovery_failed "
                "old_tunnel_id=%s error=%s",
                tunnel_id.hex(),
                str(exc),
            )

            raise


        finally:
            try:
                if (
                        not completed
                        and replacement is not None
                ):
                    await self._abort_replacement(
                        replacement,
                        tunnel_id,
                    )


            finally:
                self._recovering.discard(
                    tunnel_id
                )

class TunnelRecoveryController:
    """Управляет повторными попытками восстановления."""

    def __init__(
        self,
        *,
        recovery: TunnelRecovery,
        max_attempts: int = 3,
        retry_interval: float = 5.0,
    ) -> None:

        if (
            type(max_attempts) is not int
            or max_attempts <= 0
        ):
            raise TunnelRecoveryError(
                "Invalid recovery attempt limit"
            )

        if (
            isinstance(retry_interval, bool)
            or not isinstance(retry_interval, (int, float))
            or not math.isfinite(retry_interval)
            or retry_interval <= 0
        ):
            raise TunnelRecoveryError(
                "Invalid recovery retry interval"
            )

        self.recovery = recovery
        self.storage = recovery.storage

        self.max_attempts = max_attempts
        self.retry_interval = retry_interval

        self._statuses: dict[
            bytes,
            RecoveryAttemptStatus,
        ] = {}

        self._entries: dict[
            bytes,
            LocalTunnelEntry,
        ] = {}

        self._running: set[bytes] = set()

    def get_status(
        self,
        tunnel_id: bytes,
    ) -> RecoveryAttemptStatus | None:

        entry = self.storage.get(tunnel_id)

        if entry is None:
            return None

        if self._entries.get(tunnel_id) is not entry:
            return None

        return self._statuses.get(tunnel_id)

    def can_attempt(
        self,
        tunnel_id: bytes,
    ) -> bool:

        entry = self.storage.get(tunnel_id)

        if (
            entry is None
            or entry.role != TunnelRole.SOURCE
            or entry.state != TunnelState.DEGRADED
            or entry.is_expired()
        ):
            return False

        if tunnel_id in self._running:
            return False

        if self.recovery.is_recovering(tunnel_id):
            return False

        status = self.get_status(tunnel_id)

        if status is None:
            return True

        if (
            status.exhausted
            or status.attempts >= self.max_attempts
            or status.replacement_id is not None
        ):
            return False

        return (
            time.monotonic()
            >= status.next_attempt_at
        )

    async def attempt(
        self,
        tunnel_id: bytes,
    ) -> TunnelRecoveryResult | None:

        if not self.can_attempt(tunnel_id):
            return None

        entry = self.storage.require(tunnel_id)

        status = self.get_status(tunnel_id)

        if status is None:

            status = RecoveryAttemptStatus()

            self._statuses[tunnel_id] = status

            self._entries[tunnel_id] = entry

        self._running.add(tunnel_id)

        status.attempts += 1

        logger.info(
            "event=tunnel_recovery_attempt "
            "tunnel_id=%s attempt=%d max_attempts=%d",
            tunnel_id.hex(),
            status.attempts,
            self.max_attempts,
        )

        try:

            result = await self.recovery.recover_once(
                tunnel_id
            )

            status.replacement_id = result.new_tunnel_id

            logger.info(
                "event=tunnel_recovery_attempt_success "
                "old_tunnel_id=%s new_tunnel_id=%s "
                "attempt=%d",
                tunnel_id.hex(),
                result.new_tunnel_id.hex(),
                status.attempts,
            )

            return result

        except asyncio.CancelledError:

            status.attempts -= 1

            raise

        except TunnelRecoveryError:

            status.failures += 1

            status.next_attempt_at = (
                time.monotonic()
                + self.retry_interval
            )

            if status.attempts >= self.max_attempts:

                status.exhausted = True

                logger.warning(
                    "event=tunnel_recovery_exhausted "
                    "tunnel_id=%s attempts=%d",
                    tunnel_id.hex(),
                    status.attempts,
                )

            else:

                logger.warning(
                    "event=tunnel_recovery_retry_scheduled "
                    "tunnel_id=%s attempt=%d delay=%s",
                    tunnel_id.hex(),
                    status.attempts,
                    self.retry_interval,
                )

            return None

        finally:

            self._running.discard(tunnel_id)

    def mark_switch_failed(
            self,
            tunnel_id: bytes,
            replacement_id: bytes,
    ) -> bool:
        """Учитывает неудачное переключение туннеля."""

        status = self.get_status(tunnel_id)

        if status is None:
            return False

        if status.replacement_id != replacement_id:
            return False

        status.replacement_id = None

        status.failures += 1

        status.next_attempt_at = (
                time.monotonic()
                + self.retry_interval
        )

        status.exhausted = (
                status.attempts >= self.max_attempts
        )

        logger.warning(
            "event=tunnel_recovery_switch_failed "
            "old_tunnel_id=%s "
            "replacement_id=%s "
            "attempts=%d failures=%d exhausted=%s",
            tunnel_id.hex(),
            replacement_id.hex(),
            status.attempts,
            status.failures,
            status.exhausted,
        )

        return True

    def cleanup(self) -> int:
        """Удаляет устаревшие состояния восстановления."""

        removed = 0

        for tunnel_id in tuple(self._statuses):

            if tunnel_id in self._running:
                continue

            entry = self.storage.get(tunnel_id)

            if (
                entry is None
                or entry is not self._entries.get(tunnel_id)
                or entry.is_expired()
                or entry.state in (
                    TunnelState.CLOSING,
                    TunnelState.DEAD,
                )
            ):

                self._statuses.pop(tunnel_id, None)

                self._entries.pop(tunnel_id, None)

                removed += 1

        return removed