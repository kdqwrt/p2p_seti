from __future__ import annotations

import asyncio
import logging
import math

from collections.abc import Awaitable, Callable

from p2p.identity.identity import NodeIdentity
from p2p.protocol.constants import MessageType
from p2p.protocol.contact import Contact
from p2p.protocol.payload_codec import PayloadError

from p2p.transport.connection import (
    RpcError,
    RpcResponseTimeout,
)

from p2p.tunnel.models import (
    DEFAULT_MAX_HOPS,
    DEFAULT_TUNNEL_TTL,
    TunnelState,
)

from p2p.tunnel.build_request import (
    BuildRequestError,
    BuildReplayGuard,
    VerifiedBuildRequest,
    verify_build_request,
)

from p2p.tunnel.build_proof import (
    BuildProofError,
    create_confirmation,
    verify_confirmations,
)


from p2p.tunnel.commit_proof import (
    CommitProofError,
    verify_commit_request,
    forward_commit_request,
)

from p2p.tunnel.messages import (
    encode_tunnel_message,
)

from p2p.tunnel.storage import (
    LocalTunnelEntry,
    TunnelStorage,
    TunnelStorageError,
)

from p2p.tunnel.state_machine import (
    TunnelStateError,
)
from p2p.tunnel.route_selector import SelectedRoute

logger = logging.getLogger(__name__)


BuildResponse = tuple[MessageType, dict]

SendCallback = Callable[
    [Contact, MessageType, dict],
    Awaitable[BuildResponse],
]


class TunnelRelayError(RuntimeError):
    """Ошибка построения туннеля на ретрансляторе."""


class TunnelRelay:
    """Обработка запросов построения туннелей."""

    def __init__(
        self,
        *,
        identity: NodeIdentity,
        storage: TunnelStorage,
        send: SendCallback,
        max_hops: int = DEFAULT_MAX_HOPS,
        max_ttl_seconds: int = DEFAULT_TUNNEL_TTL,
        build_timeout: float = 15.0,
        replay_guard: BuildReplayGuard | None = None,
    ) -> None:
        if storage.local_node_id != identity.node_id:
            raise TunnelRelayError(
                "Storage identity mismatch"
            )

        if not callable(send):
            raise TunnelRelayError(
                "Invalid send callback"
            )

        if (
            type(max_hops) is not int
            or not 4 <= max_hops <= 255
        ):
            raise TunnelRelayError(
                "Invalid max_hops"
            )

        if (
            type(max_ttl_seconds) is not int
            or not 1 <= max_ttl_seconds <= 0xFFFFFFFF
        ):
            raise TunnelRelayError(
                "Invalid max_ttl_seconds"
            )

        if (
            isinstance(build_timeout, bool)
            or not isinstance(build_timeout, (int, float))
            or not math.isfinite(build_timeout)
            or build_timeout <= 0
        ):
            raise TunnelRelayError(
                "Invalid build_timeout"
            )

        self.identity = identity
        self.storage = storage
        self.send = send

        self.max_hops = max_hops
        self.max_ttl_seconds = max_ttl_seconds
        self.build_timeout = build_timeout

        self.replay_guard = (
            replay_guard
            if replay_guard is not None
            else BuildReplayGuard()
        )

        self._ready: dict[
            bytes,
            VerifiedBuildRequest,
        ] = {}

        self._committing: set[bytes] = set()

    def is_ready(
        self,
        tunnel_id: bytes,
    ) -> bool:
        """Проверяет локальную готовность участника."""

        if tunnel_id not in self._ready:
            return False

        entry = self.storage.get(tunnel_id)

        return (
            entry is not None
            and entry.state in (
                TunnelState.BUILDING,
                TunnelState.ACTIVE,
            )
            and not entry.is_expired()
        )

    def get_ready_request(
        self,
        tunnel_id: bytes,
    ) -> VerifiedBuildRequest | None:
        if not self.is_ready(tunnel_id):
            return None

        return self._ready[tunnel_id]

    def get_close_route(
            self,
            tunnel_id: bytes,
    ) -> SelectedRoute | None:
        """Возвращает маршрут для закрытия туннеля."""

        entry = self.storage.get(tunnel_id)

        if (
                entry is None
                or entry.state == TunnelState.DEAD
                or entry.is_expired()
        ):
            return None

        request = self._ready.get(tunnel_id)

        if request is None:
            return None

        if request.selected.route != entry.tunnel.route:
            return None

        return request.selected

    def cleanup_ready(self) -> int:
        """Удаляет устаревшие записи готовности."""

        stale = [
            tunnel_id
            for tunnel_id in self._ready
            if not self.is_ready(tunnel_id)
        ]

        for tunnel_id in stale:
            del self._ready[tunnel_id]

        self.replay_guard.cleanup()

        return len(stale)

    def _failure(
        self,
        tunnel_id: bytes,
        code: str,
        reason: str,
        *,
        failed_node_id: bytes | None = None,
    ) -> BuildResponse:
        """Формирует корректный ответ об ошибке."""

        if failed_node_id is None:
            failed_node_id = self.identity.node_id

        payload = {
            "tunnel_id": tunnel_id,
            "failed_node_id": failed_node_id,
            "code": code,
            "reason": reason,
        }

        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_FAIL,
            payload,
        )

        logger.warning(
            "event=tunnel_build_failed "
            "tunnel_id=%s local_node_id=%s "
            "failed_node_id=%s code=%s",
            tunnel_id.hex(),
            self.identity.node_id.hex(),
            failed_node_id.hex(),
            code,
        )

        return (
            MessageType.TUNNEL_BUILD_FAIL,
            payload,
        )

    def _discard_local(
        self,
        entry: LocalTunnelEntry,
        reason: str,
    ) -> None:
        """Удаляет локальный незавершённый туннель."""

        tunnel_id = entry.tunnel_id

        self._ready.pop(
            tunnel_id,
            None,
        )

        machine = entry.state_machine

        if machine.state == TunnelState.BUILDING:
            machine.fail_build(reason)

        elif machine.state in (
            TunnelState.ACTIVE,
            TunnelState.DEGRADED,
        ):
            machine.begin_close(reason)

        if machine.state == TunnelState.CLOSING:
            machine.finish_close(reason)

        if (
            machine.state == TunnelState.DEAD
            and self.storage.get(tunnel_id) is entry
        ):
            self.storage.remove(tunnel_id)

        logger.info(
            "event=tunnel_local_cleanup "
            "tunnel_id=%s reason=%s",
            tunnel_id.hex(),
            reason,
        )

    async def _forward_build(
        self,
        request: VerifiedBuildRequest,
    ) -> BuildResponse:
        """Передаёт BUILD строго следующему участнику."""

        next_contact = request.next_contact

        if next_contact is None:
            raise TunnelRelayError(
                "Destination has no next hop"
            )

        timeout = min(
            self.build_timeout,
            request.tunnel.remaining_ttl(),
        )

        if timeout <= 0:
            raise TimeoutError(
                "Tunnel TTL expired"
            )

        logger.info(
            "event=tunnel_build_forwarded "
            "tunnel_id=%s local_node_id=%s "
            "next_node_id=%s hop_index=%d",
            request.tunnel.tunnel_id.hex(),
            self.identity.node_id.hex(),
            next_contact.node_id.hex(),
            request.hop_index + 1,
        )

        return await asyncio.wait_for(
            self.send(
                next_contact,
                MessageType.TUNNEL_BUILD,
                request.forward_payload(),
            ),
            timeout=timeout,
        )

    def _check_response(
        self,
        request: VerifiedBuildRequest,
        response_type: MessageType,
        response: dict,
    ) -> None:
        """Проверяет ответ следующего участника."""

        if response_type not in (
            MessageType.TUNNEL_BUILD_OK,
            MessageType.TUNNEL_BUILD_FAIL,
        ):
            raise TunnelRelayError(
                "Unexpected BUILD response type"
            )

        encode_tunnel_message(
            response_type,
            response,
        )

        if (
            response["tunnel_id"]
            != request.tunnel.tunnel_id
        ):
            raise TunnelRelayError(
                "Response TunnelID mismatch"
            )

        if response_type == MessageType.TUNNEL_BUILD_FAIL:
            downstream_ids = (
                request.tunnel.route.nodes[
                    request.hop_index + 1:
                ]
            )

            if response["failed_node_id"] not in downstream_ids:
                raise TunnelRelayError(
                    "Invalid failed_node_id"
                )

    async def handle_build(
        self,
        payload: dict,
        *,
        peer_node_id: bytes,
    ) -> BuildResponse:
        """Обрабатывает входящий TUNNEL_BUILD."""

        if not isinstance(payload, dict):
            raise PayloadError(
                "BUILD payload must be a map"
            )

        tunnel_id = payload.get("tunnel_id")

        if (
            not isinstance(tunnel_id, bytes)
            or len(tunnel_id) != 16
        ):
            raise PayloadError(
                "Invalid tunnel_id"
            )

        self.cleanup_ready()

        # Сначала проверяем запрос.
        # До проверки ничего не регистрируем.
        try:
            request = verify_build_request(
                payload,
                local_node_id=self.identity.node_id,
                peer_node_id=peer_node_id,
                max_hops=self.max_hops,
                max_ttl_seconds=self.max_ttl_seconds,
            )

        except (
            BuildRequestError,
            BuildProofError,
            PayloadError,
        ):
            return self._failure(
                tunnel_id,
                "INVALID_BUILD",
                "BUILD verification failed",
            )

        # Защита от повторного построения.
        try:
            self.replay_guard.accept(request)

        except BuildRequestError:
            return self._failure(
                tunnel_id,
                "BUILD_REJECTED",
                "BUILD replay or capacity rejection",
            )

        # Создаём локальную запись.
        try:
            entry = self.storage.add(
                request.tunnel
            )

        except TunnelStorageError:
            return self._failure(
                tunnel_id,
                "STORAGE_ERROR",
                "Cannot register local tunnel",
            )

        logger.info(
            "event=tunnel_build_received "
            "tunnel_id=%s local_node_id=%s "
            "peer_node_id=%s hop_index=%d",
            tunnel_id.hex(),
            self.identity.node_id.hex(),
            peer_node_id.hex(),
            request.hop_index,
        )

        try:
            downstream_confirmations = []

            if not request.is_destination:
                response_type, response = (
                    await self._forward_build(
                        request
                    )
                )

                self._check_response(
                    request,
                    response_type,
                    response,
                )

                if (
                    response_type
                    == MessageType.TUNNEL_BUILD_FAIL
                ):
                    self._discard_local(
                        entry,
                        "downstream_build_failed",
                    )

                    return response_type, response

                downstream_confirmations = (
                    response["confirmations"]
                )

                # Проверяем все подписи следующих
                # участников, а не только ближайшего.
                verify_confirmations(
                    downstream_confirmations,
                    request.tunnel,
                    request.selected,
                    first_hop=request.hop_index + 1,
                )

            if request.tunnel.is_expired():
                raise TimeoutError(
                    "Tunnel TTL expired"
                )

            if entry.state != TunnelState.BUILDING:
                raise TunnelRelayError(
                    "Unexpected local tunnel state"
                )

            own_confirmation = create_confirmation(
                self.identity,
                request.tunnel,
                request.selected,
            )

            confirmations = [
                own_confirmation,
                *downstream_confirmations,
            ]

            # Проверяем итоговую цепочку.
            confirmed_nodes = verify_confirmations(
                confirmations,
                request.tunnel,
                request.selected,
                first_hop=request.hop_index,
            )

            for node_id in confirmed_nodes:
                entry.state_machine.confirm_node(
                    node_id
                )

            response = {
                "tunnel_id": tunnel_id,
                "confirmations": confirmations,
            }

            encode_tunnel_message(
                MessageType.TUNNEL_BUILD_OK,
                response,
            )

            # Локальная готовность не равна
            # глобальной активации туннеля.
            self._ready[tunnel_id] = request

            logger.info(
                "event=tunnel_local_ready "
                "tunnel_id=%s local_node_id=%s "
                "hop_index=%d confirmations=%d",
                tunnel_id.hex(),
                self.identity.node_id.hex(),
                request.hop_index,
                len(confirmations),
            )

            return (
                MessageType.TUNNEL_BUILD_OK,
                response,
            )

        except asyncio.CancelledError:
            self._discard_local(
                entry,
                "build_cancelled",
            )

            raise


        except (TimeoutError, RpcResponseTimeout):
            self._discard_local(
                entry,
                "build_timeout",
            )

            return self._failure(
                tunnel_id,
                "BUILD_TIMEOUT",
                "Tunnel build timed out",
            )

        except (OSError, RpcError):
            self._discard_local(
                entry,
                "relay_unavailable",
            )

            failed_node_id = (
                request.next_contact.node_id
                if request.next_contact is not None
                else self.identity.node_id
            )

            return self._failure(
                tunnel_id,
                "RELAY_UNAVAILABLE",
                "Next participant is unavailable",
                failed_node_id=failed_node_id,
            )

        except (
            BuildProofError,
            BuildRequestError,
            PayloadError,
            TunnelRelayError,
            TunnelStateError,
            TunnelStorageError,
        ):
            self._discard_local(
                entry,
                "invalid_build_response",
            )

            return self._failure(
                tunnel_id,
                "INVALID_BUILD_RESPONSE",
                "BUILD confirmation verification failed",
            )

        except Exception:
            self._discard_local(
                entry,
                "unexpected_build_error",
            )

            logger.exception(
                "event=tunnel_unexpected_build_error "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )

            raise



    async def _forward_commit(
        self,
        request: VerifiedBuildRequest,
        payload: dict,
        *,
        peer_node_id: bytes,
    ) -> BuildResponse:
        """Передаёт COMMIT следующему участнику."""

        next_contact = request.next_contact

        if next_contact is None:
            raise TunnelRelayError(
                "Destination has no next hop"
            )

        forwarded = forward_commit_request(
            payload,
            request.tunnel,
            request.selected,
            local_node_id=self.identity.node_id,
            peer_node_id=peer_node_id,
        )

        timeout = min(
            self.build_timeout,
            request.tunnel.remaining_ttl(),
        )

        if timeout <= 0:
            raise TimeoutError(
                "Tunnel TTL expired"
            )

        logger.info(
            "event=tunnel_commit_forwarded "
            "tunnel_id=%s local_node_id=%s "
            "next_node_id=%s hop_index=%d",
            request.tunnel.tunnel_id.hex(),
            self.identity.node_id.hex(),
            next_contact.node_id.hex(),
            forwarded["hop_index"],
        )

        return await asyncio.wait_for(
            self.send(
                next_contact,
                MessageType.TUNNEL_COMMIT,
                forwarded,
            ),
            timeout=timeout,
        )

    def _check_commit_response(
        self,
        request: VerifiedBuildRequest,
        response_type: MessageType,
        response: dict,
    ) -> None:
        """Проверяет ответ на команду активации."""

        if response_type not in (
            MessageType.TUNNEL_COMMIT_OK,
            MessageType.TUNNEL_BUILD_FAIL,
        ):
            raise TunnelRelayError(
                "Unexpected COMMIT response type"
            )

        encode_tunnel_message(
            response_type,
            response,
        )

        if (
            response["tunnel_id"]
            != request.tunnel.tunnel_id
        ):
            raise TunnelRelayError(
                "COMMIT response TunnelID mismatch"
            )

        if response_type == MessageType.TUNNEL_BUILD_FAIL:
            downstream_ids = (
                request.tunnel.route.nodes[
                    request.hop_index + 1:
                ]
            )

            if response["failed_node_id"] not in downstream_ids:
                raise TunnelRelayError(
                    "Invalid failed_node_id"
                )

    async def handle_commit(
        self,
        payload: dict,
        *,
        peer_node_id: bytes,
    ) -> BuildResponse:
        """Обрабатывает подписанную команду активации."""

        if not isinstance(payload, dict):
            raise PayloadError(
                "COMMIT payload must be a map"
            )

        tunnel_id = payload.get("tunnel_id")

        if (
            not isinstance(tunnel_id, bytes)
            or len(tunnel_id) != 16
        ):
            raise PayloadError(
                "Invalid tunnel_id"
            )

        self.cleanup_ready()

        request = self.get_ready_request(
            tunnel_id
        )

        if request is None:
            return self._failure(
                tunnel_id,
                "TUNNEL_NOT_READY",
                "Tunnel is not locally ready",
            )

        entry = self.storage.get(tunnel_id)

        if entry is None:
            return self._failure(
                tunnel_id,
                "TUNNEL_NOT_FOUND",
                "Local tunnel does not exist",
            )

        # Проверяем подпись до изменения состояния.
        # Некорректный запрос не уничтожает туннель.
        try:
            confirmed_nodes = verify_commit_request(
                payload,
                request.tunnel,
                request.selected,
                local_node_id=self.identity.node_id,
                peer_node_id=peer_node_id,
            )

        except (
            CommitProofError,
            BuildProofError,
            PayloadError,
        ):
            return self._failure(
                tunnel_id,
                "INVALID_COMMIT",
                "COMMIT verification failed",
            )

        # Повторный корректный COMMIT безопасен.
        if entry.is_active:
            logger.info(
                "event=tunnel_commit_duplicate "
                "tunnel_id=%s local_node_id=%s",
                tunnel_id.hex(),
                self.identity.node_id.hex(),
            )

            return (
                MessageType.TUNNEL_COMMIT_OK,
                {"tunnel_id": tunnel_id},
            )

        if tunnel_id in self._committing:
            return self._failure(
                tunnel_id,
                "COMMIT_IN_PROGRESS",
                "Tunnel activation is in progress",
            )

        if entry.state != TunnelState.BUILDING:
            return self._failure(
                tunnel_id,
                "INVALID_TUNNEL_STATE",
                "Tunnel cannot be activated",
            )

        self._committing.add(tunnel_id)

        logger.info(
            "event=tunnel_commit_received "
            "tunnel_id=%s local_node_id=%s "
            "peer_node_id=%s hop_index=%d",
            tunnel_id.hex(),
            self.identity.node_id.hex(),
            peer_node_id.hex(),
            request.hop_index,
        )

        try:
            # Сначала активируем следующих участников.
            if not request.is_destination:
                response_type, response = (
                    await self._forward_commit(
                        request,
                        payload,
                        peer_node_id=peer_node_id,
                    )
                )

                self._check_commit_response(
                    request,
                    response_type,
                    response,
                )

                if (
                    response_type
                    == MessageType.TUNNEL_BUILD_FAIL
                ):
                    self._discard_local(
                        entry,
                        "downstream_commit_failed",
                    )

                    return response_type, response

            # За время ожидания ответа TTL мог истечь.
            if request.tunnel.is_expired():
                raise TimeoutError(
                    "Tunnel TTL expired"
                )

            if self.storage.get(tunnel_id) is not entry:
                raise TunnelRelayError(
                    "Local tunnel was removed"
                )

            if entry.state != TunnelState.BUILDING:
                raise TunnelRelayError(
                    "Unexpected local tunnel state"
                )

            machine = entry.state_machine

            # Теперь известны подписи всех участников.
            for node_id in confirmed_nodes:
                machine.confirm_node(node_id)

            if machine.pending_confirmations:
                raise TunnelRelayError(
                    "Incomplete tunnel confirmations"
                )

            machine.activate()

            response = {
                "tunnel_id": tunnel_id,
            }

            encode_tunnel_message(
                MessageType.TUNNEL_COMMIT_OK,
                response,
            )

            logger.info(
                "event=tunnel_activated "
                "tunnel_id=%s local_node_id=%s "
                "hop_index=%d confirmations=%d",
                tunnel_id.hex(),
                self.identity.node_id.hex(),
                request.hop_index,
                len(confirmed_nodes),
            )

            return (
                MessageType.TUNNEL_COMMIT_OK,
                response,
            )

        except asyncio.CancelledError:
            self._discard_local(
                entry,
                "commit_cancelled",
            )

            raise


        except (TimeoutError, RpcResponseTimeout):
            self._discard_local(
                entry,
                "commit_timeout",
            )

            return self._failure(
                tunnel_id,
                "COMMIT_TIMEOUT",
                "Tunnel activation timed out",
            )

        except (OSError, RpcError):
            self._discard_local(
                entry,
                "commit_relay_unavailable",
            )

            failed_node_id = (
                request.next_contact.node_id
                if request.next_contact is not None
                else self.identity.node_id
            )

            return self._failure(
                tunnel_id,
                "RELAY_UNAVAILABLE",
                "Next participant is unavailable",
                failed_node_id=failed_node_id,
            )

        except (
            CommitProofError,
            BuildProofError,
            BuildRequestError,
            PayloadError,
            TunnelRelayError,
            TunnelStateError,
            TunnelStorageError,
        ):
            self._discard_local(
                entry,
                "invalid_commit_response",
            )

            return self._failure(
                tunnel_id,
                "INVALID_COMMIT_RESPONSE",
                "Tunnel activation failed",
            )

        except Exception:
            self._discard_local(
                entry,
                "unexpected_commit_error",
            )

            logger.exception(
                "event=tunnel_unexpected_commit_error "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )

            raise

        finally:
            self._committing.discard(tunnel_id)

