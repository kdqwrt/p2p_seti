from __future__ import annotations

import asyncio
import logging
import time

from dataclasses import dataclass

from p2p.tunnel.models import TunnelState

from p2p.tunnel.storage import (
    TunnelStorage,
    TunnelRole,
    LocalTunnelEntry,
)

from p2p.tunnel.manager import TunnelManager

from p2p.tunnel.closing import TunnelCloser

from p2p.tunnel.recovery import (
    TunnelRecoveryResult,
    CheckE2ECallback,
)

from p2p.tunnel.app_manager import (
    ApplicationMessageManager,
    MessageRetryResult,
)


logger = logging.getLogger(__name__)


class TunnelSwitchError(RuntimeError):
    """Ошибка переключения туннеля."""


@dataclass(frozen=True, slots=True)
class TunnelReplacement:
    """Соответствие старого и нового туннелей."""

    old_tunnel_id: bytes

    new_tunnel_id: bytes

    destination_node_id: bytes

    switched_at: float


@dataclass(frozen=True, slots=True)
class TunnelSwitchResult:
    """Результат переключения туннеля."""

    replacement: TunnelReplacement

    remote_close_confirmed: bool

    retry_result: MessageRetryResult | None

    retry_error: str | None = None

    @property
    def old_tunnel_id(self) -> bytes:
        return self.replacement.old_tunnel_id

    @property
    def new_tunnel_id(self) -> bytes:
        return self.replacement.new_tunnel_id


class TunnelSwitcher:
    """Переключает передачу на восстановленный туннель."""

    def __init__(
        self,
        *,
        storage: TunnelStorage,
        manager: TunnelManager,
        closer: TunnelCloser,
        app_manager: ApplicationMessageManager,
        check_e2e: CheckE2ECallback,
        retry_limit: int = 100,
        replacement_history_limit: int = 1024,
    ) -> None:

        if manager.storage is not storage:
            raise TunnelSwitchError(
                "Tunnel manager storage mismatch"
            )

        if closer.storage is not storage:
            raise TunnelSwitchError(
                "Tunnel closer storage mismatch"
            )

        if app_manager.storage is not storage:
            raise TunnelSwitchError(
                "Application manager storage mismatch"
            )

        if not callable(check_e2e):
            raise TunnelSwitchError(
                "Invalid E2E check callback"
            )

        if (
            type(retry_limit) is not int
            or not 1 <= retry_limit <= 10000
        ):
            raise TunnelSwitchError(
                "Invalid message retry limit"
            )

        if (
            type(replacement_history_limit) is not int
            or replacement_history_limit <= 0
        ):
            raise TunnelSwitchError(
                "Invalid replacement history limit"
            )

        self.storage = storage
        self.manager = manager
        self.closer = closer
        self.app_manager = app_manager
        self.check_e2e = check_e2e

        self.retry_limit = retry_limit

        self.replacement_history_limit = (
            replacement_history_limit
        )

        self._replacements: dict[
            bytes, TunnelReplacement
        ] = {}

        self._switching: set[bytes] = set()

        self._switching_peers: set[bytes] = set()

    def is_switching(
        self,
        tunnel_id: bytes,
    ) -> bool:

        return tunnel_id in self._switching

    def is_switching_peer(
        self,
        peer_node_id: bytes,
    ) -> bool:
        """Проверяет переключение туннеля для получателя."""

        return peer_node_id in self._switching_peers

    def get_replacement(
        self,
        tunnel_id: bytes,
    ) -> TunnelReplacement | None:

        return self._replacements.get(
            tunnel_id
        )

    def resolve_tunnel_id(
        self,
        tunnel_id: bytes,
    ) -> bytes:
        """Находит последний TunnelID в цепочке замен."""

        current = tunnel_id

        visited = set()

        while current in self._replacements:

            if current in visited:
                raise TunnelSwitchError(
                    "Tunnel replacement cycle"
                )

            visited.add(current)

            current = self._replacements[
                current
            ].new_tunnel_id

        return current

    def get_active_replacement(
        self,
        tunnel_id: bytes,
    ) -> bytes | None:
        """Возвращает только готовый защищённый туннель."""

        resolved = self.resolve_tunnel_id(
            tunnel_id
        )

        entry = self.storage.get(resolved)

        if (
            entry is None
            or entry.role != TunnelRole.SOURCE
            or not entry.is_active
        ):
            return None

        if self.check_e2e(resolved) is not True:
            return None

        return resolved

    def _validate_recovery(
        self,
        result: TunnelRecoveryResult,
    ) -> tuple[
        LocalTunnelEntry,
        LocalTunnelEntry,
    ]:

        if not isinstance(
            result,
            TunnelRecoveryResult,
        ):
            raise TunnelSwitchError(
                "Invalid recovery result"
            )

        old_id = result.old_tunnel_id

        new_id = result.new_tunnel_id

        if old_id == new_id:
            raise TunnelSwitchError(
                "Replacement must have a new TunnelID"
            )

        if old_id in self._replacements:
            raise TunnelSwitchError(
                "Tunnel has already been replaced"
            )

        old_entry = self.storage.get(old_id)

        new_entry = self.storage.get(new_id)

        if old_entry is None:
            raise TunnelSwitchError(
                "Original tunnel not found"
            )

        if old_entry.role != TunnelRole.SOURCE:
            raise TunnelSwitchError(
                "Only source can switch tunnel"
            )

        if (
            old_entry.state != TunnelState.DEGRADED
            or old_entry.is_expired()
        ):
            raise TunnelSwitchError(
                "Original tunnel is not degraded"
            )

        if (
            new_entry is None
            or new_entry.role != TunnelRole.SOURCE
            or not new_entry.is_active
        ):
            raise TunnelSwitchError(
                "Replacement tunnel is not active"
            )

        old_route = old_entry.tunnel.route

        new_route = new_entry.tunnel.route

        if new_entry.tunnel != result.new_tunnel:
            raise TunnelSwitchError(
                "Replacement tunnel mismatch"
            )

        if (
            old_route.source_node_id
            != new_route.source_node_id
        ):
            raise TunnelSwitchError(
                "Replacement source mismatch"
            )

        if (
            old_route.destination_node_id
            != new_route.destination_node_id
        ):
            raise TunnelSwitchError(
                "Replacement destination mismatch"
            )

        if new_route.relay_count < 3:
            raise TunnelSwitchError(
                "Insufficient replacement relays"
            )

        if (
            set(new_route.relay_node_ids)
            & result.diagnosis.excluded_node_ids
        ):
            raise TunnelSwitchError(
                "Replacement contains unavailable relay"
            )

        selected = self.manager.get_selected_route(
            new_id
        )

        if (
            selected is None
            or selected.route != new_route
        ):
            raise TunnelSwitchError(
                "Replacement route unavailable"
            )

        if self.check_e2e(new_id) is not True:
            raise TunnelSwitchError(
                "Replacement E2E session is not established"
            )

        if new_id in self._replacements:
            raise TunnelSwitchError(
                "Replacement tunnel was already replaced"
            )



        return old_entry, new_entry

    def _remember_replacement(
        self,
        replacement: TunnelReplacement,
    ) -> None:

        self._replacements[
            replacement.old_tunnel_id
        ] = replacement

        while (
            len(self._replacements)
            > self.replacement_history_limit
        ):

            oldest_id = next(
                iter(self._replacements)
            )

            self._replacements.pop(
                oldest_id,
                None,
            )

    async def switch(
        self,
        result: TunnelRecoveryResult,
    ) -> TunnelSwitchResult:
        """Переключает маршрут и повторяет отправку."""

        old_entry, new_entry = (
            self._validate_recovery(result)
        )

        old_id = old_entry.tunnel_id

        new_id = new_entry.tunnel_id

        destination = (
            new_entry.tunnel.route.destination_node_id
        )

        if old_id in self._switching:
            raise TunnelSwitchError(
                "Tunnel switch already in progress"
            )

        if destination in self._switching_peers:
            raise TunnelSwitchError(
                "Destination switch already in progress"
            )

        if self.app_manager.is_retrying(destination):
            raise TunnelSwitchError(
                "Message retry already in progress"
            )

        self._switching.add(old_id)

        self._switching_peers.add(destination)

        remote_confirmed = False

        retry_result = None

        retry_error = None

        try:

            replacement = TunnelReplacement(
                old_tunnel_id=old_id,
                new_tunnel_id=new_id,
                destination_node_id=destination,
                switched_at=time.time(),
            )

            # Сохраняем соответствие до закрытия
            # старого туннеля.
            self._remember_replacement(
                replacement
            )

            logger.info(
                "event=tunnel_switch_started "
                "old_tunnel_id=%s "
                "new_tunnel_id=%s destination=%s",
                old_id.hex(),
                new_id.hex(),
                destination.hex(),
            )

            # Прерываем ожидание ACK старого
            # неактивного туннеля.
            self.app_manager.cleanup()

            try:

                remote_confirmed = (
                    await self.closer.close_tunnel(
                        old_id,
                        reason="tunnel_replaced",
                    )
                ) is True

            except asyncio.CancelledError:
                raise

            except Exception as exc:

                logger.warning(
                    "event=tunnel_switch_close_failed "
                    "old_tunnel_id=%s error_type=%s",
                    old_id.hex(),
                    type(exc).__name__,
                )

            finally:

                self.manager.cleanup_routes()

                self.app_manager.cleanup()

            if not remote_confirmed:

                logger.warning(
                    "event=tunnel_switch_remote_close_unconfirmed "
                    "old_tunnel_id=%s",
                    old_id.hex(),
                )

            # Ожидаем фактического завершения отправок
            # через старый туннель.
            pending_completed = (
                await self.app_manager.wait_pending_messages(
                    old_id,
                )
            )

            if not pending_completed:
                logger.warning(
                    "event=tunnel_switch_pending_wait_timeout "
                    "old_tunnel_id=%s new_tunnel_id=%s",
                    old_id.hex(),
                    new_id.hex(),
                )

            current = self.storage.get(new_id)

            if (
                    current is not new_entry
                    or not new_entry.is_active
                    or self.check_e2e(new_id) is not True
            ):

                retry_error = (
                    "Replacement tunnel is not ready"
                )

            elif not pending_completed:

                retry_error = (
                    "Previous message operations are still pending"
                )

            else:

                try:

                    retry_result = (
                        await self.app_manager.retry_all_unconfirmed(
                            new_id,
                            batch_size=self.retry_limit,
                            max_batches=10,
                        )
                    )

                    remaining = (
                        self.app_manager.has_unconfirmed_messages(
                            destination
                        )
                    )

                    logger.info(
                        "event=tunnel_switch_retry_queue_status "
                        "new_tunnel_id=%s "
                        "delivered=%d failed=%d skipped=%d "
                        "remaining=%s",
                        new_id.hex(),
                        retry_result.delivered_count,
                        retry_result.failed_count,
                        retry_result.skipped_count,
                        remaining,
                    )

                except asyncio.CancelledError:
                    raise

                except Exception as exc:

                    retry_error = type(exc).__name__

                    logger.warning(
                        "event=tunnel_switch_retry_failed "
                        "new_tunnel_id=%s error_type=%s",
                        new_id.hex(),
                        retry_error,
                    )

            logger.info(
                "event=tunnel_switch_completed "
                "old_tunnel_id=%s "
                "new_tunnel_id=%s "
                "remote_close_confirmed=%s "
                "replacement_ready=%s "
                "retry_error=%s",
                old_id.hex(),
                new_id.hex(),
                remote_confirmed,
                self.get_active_replacement(old_id)
                is not None,
                retry_error,
            )

            return TunnelSwitchResult(
                replacement=replacement,
                remote_close_confirmed=remote_confirmed,
                retry_result=retry_result,
                retry_error=retry_error,
            )

        finally:

            self._switching.discard(old_id)

            self._switching_peers.discard(
                destination
            )
