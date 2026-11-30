from __future__ import annotations

import asyncio
import logging
import math

from p2p.identity.identity import NodeIdentity

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.transport.connection import (
    RpcError,
    RpcResponseTimeout,
)

from p2p.tunnel.models import (
    DEFAULT_TUNNEL_TTL,
    Tunnel,
    TunnelState,
)

from p2p.tunnel.route_selector import (
    RouteSelector,
    SelectedRoute,
    RouteSelectionError,
)

from p2p.tunnel.storage import (
    TunnelStorage,
    LocalTunnelEntry,
    TunnelStorageError,
)

from p2p.tunnel.state_machine import (
    TunnelStateError,
)

from p2p.tunnel.build_request import (
    BuildRequestError,
    create_build_request,
)

from p2p.tunnel.build_proof import (
    BuildProofError,
    verify_confirmations,
)

from p2p.tunnel.commit_proof import (
    CommitProofError,
    create_commit_request,
)

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.relay import SendCallback


logger = logging.getLogger(__name__)


class TunnelManagerError(RuntimeError):
    """Ошибка управления туннелем."""


class TunnelBuildError(TunnelManagerError):
    """Ошибка построения или активации."""

    def __init__(
        self,
        code: str,
        reason: str,
        *,
        failed_node_id: bytes | None = None,
    ):
        super().__init__(f"{code}: {reason}")

        self.code = code
        self.reason = reason
        self.failed_node_id = failed_node_id


class TunnelManager:
    """Управляет туннелями со стороны отправителя."""

    def __init__(
        self,
        *,
        identity: NodeIdentity,
        storage: TunnelStorage,
        route_selector: RouteSelector,
        send: SendCallback,
        ttl_seconds: int = DEFAULT_TUNNEL_TTL,
        build_timeout: float = 15.0,
    ) -> None:

        if storage.local_node_id != identity.node_id:
            raise TunnelManagerError(
                "Storage identity mismatch"
            )

        if not callable(send):
            raise TunnelManagerError(
                "Invalid send callback"
            )

        if not callable(
            getattr(route_selector, "select_route", None)
        ):
            raise TunnelManagerError(
                "Invalid route selector"
            )

        if (
            type(ttl_seconds) is not int
            or not 1 <= ttl_seconds <= 0xFFFFFFFF
        ):
            raise TunnelManagerError(
                "Invalid ttl_seconds"
            )

        if (
            isinstance(build_timeout, bool)
            or not isinstance(build_timeout, (int, float))
            or not math.isfinite(build_timeout)
            or build_timeout <= 0
            or build_timeout >= ttl_seconds
        ):
            raise TunnelManagerError(
                "Invalid build_timeout"
            )

        self.identity = identity
        self.storage = storage
        self.route_selector = route_selector
        self.send = send

        self.ttl_seconds = ttl_seconds
        self.build_timeout = build_timeout

        self._routes: dict[
            bytes,
            SelectedRoute,
        ] = {}

    def get_selected_route(
        self,
        tunnel_id: bytes,
    ) -> SelectedRoute | None:
        """Возвращает маршрут существующего туннеля."""

        entry = self.storage.get(tunnel_id)

        if (
            entry is None
            or entry.state == TunnelState.DEAD
            or entry.is_expired()
        ):
            self._routes.pop(tunnel_id, None)

            return None

        return self._routes.get(tunnel_id)

    def get_active_tunnels(
        self,
        destination_node_id: bytes,
    ) -> tuple[Tunnel, ...]:
        """Возвращает активные исходящие туннели."""

        return tuple(
            entry.tunnel
            for entry in self.storage.active_to(
                destination_node_id
            )
        )

    def cleanup_routes(self) -> int:
        """Удаляет устаревшие сведения о маршрутах."""

        before = len(self._routes)

        for tunnel_id in tuple(self._routes):
            self.get_selected_route(tunnel_id)

        return before - len(self._routes)

    def _discard_local(
        self,
        entry: LocalTunnelEntry,
        reason: str,
    ) -> None:
        """Очищает локальное состояние при ошибке."""

        tunnel_id = entry.tunnel_id

        self._routes.pop(tunnel_id, None)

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
            "event=tunnel_source_cleanup "
            "tunnel_id=%s reason=%s",
            tunnel_id.hex(),
            reason,
        )

    def _check_response(
        self,
        tunnel: Tunnel,
        response_type: MessageType,
        response: dict,
        *,
        expected_type: MessageType,
    ) -> dict:
        """Проверяет ответ первого ретранслятора."""

        if response_type not in (
            expected_type,
            MessageType.TUNNEL_BUILD_FAIL,
        ):
            raise TunnelBuildError(
                "INVALID_RESPONSE",
                "Unexpected response type",
            )

        encoded = encode_tunnel_message(
            response_type,
            response,
        )

        response = decode_tunnel_message(
            response_type,
            encoded,
        )

        if response["tunnel_id"] != tunnel.tunnel_id:
            raise TunnelBuildError(
                "INVALID_RESPONSE",
                "Response TunnelID mismatch",
            )

        if response_type == MessageType.TUNNEL_BUILD_FAIL:
            failed_node_id = response["failed_node_id"]

            if failed_node_id not in tunnel.route.nodes[1:]:
                raise TunnelBuildError(
                    "INVALID_RESPONSE",
                    "Invalid failed_node_id",
                )

            raise TunnelBuildError(
                response["code"],
                response["reason"],
                failed_node_id=failed_node_id,
            )

        return response

    def _check_building(
        self,
        entry: LocalTunnelEntry,
    ) -> None:
        """Проверяет состояние после сетевого ожидания."""

        if entry.is_expired():
            raise TunnelBuildError(
                "TTL_EXPIRED",
                "Tunnel TTL expired",
            )

        if self.storage.get(entry.tunnel_id) is not entry:
            raise TunnelBuildError(
                "INVALID_STATE",
                "Local tunnel was removed",
            )

        if entry.state != TunnelState.BUILDING:
            raise TunnelBuildError(
                "INVALID_STATE",
                "Tunnel is not in BUILDING state",
            )

    async def _exchange(
        self,
        entry: LocalTunnelEntry,
        selected: SelectedRoute,
        message_type: MessageType,
        payload: dict,
        *,
        expected_type: MessageType,
        deadline: float,
    ) -> dict:
        """Отправляет запрос строго первому ретранслятору."""

        self._check_building(entry)

        remaining = (
            deadline
            - asyncio.get_running_loop().time()
        )

        timeout = min(
            remaining,
            entry.remaining_ttl(),
        )

        if timeout <= 0:
            raise TimeoutError(
                "Tunnel build deadline exceeded"
            )

        logger.info(
            "event=tunnel_source_request "
            "tunnel_id=%s message_type=%s "
            "first_hop=%s",
            entry.tunnel_id.hex(),
            message_type.name,
            selected.first_hop.node_id.hex(),
        )

        response_type, response = await asyncio.wait_for(
            self.send(
                selected.first_hop,
                message_type,
                payload,
            ),
            timeout=timeout,
        )

        self._check_building(entry)

        return self._check_response(
            entry.tunnel,
            response_type,
            response,
            expected_type=expected_type,
        )

    async def build_tunnel(
        self,
        destination_node_id: bytes,
        *,
        excluded_node_ids: set[bytes] | None = None,
    ) -> Tunnel:
        """Выбирает маршрут и строит активный туннель."""

        self.cleanup_routes()

        try:
            selected = await asyncio.wait_for(
                self.route_selector.select_route(
                    destination_node_id,
                    excluded_node_ids=excluded_node_ids,
                ),
                timeout=self.build_timeout,
            )

        except asyncio.CancelledError:
            raise

        except TimeoutError as exc:
            raise TunnelBuildError(
                "ROUTE_TIMEOUT",
                "Route selection timed out",
            ) from exc

        except RouteSelectionError as exc:
            raise TunnelBuildError(
                "ROUTE_SELECTION_FAILED",
                str(exc),
            ) from exc

        if (
            selected.destination.node_id
            != destination_node_id
        ):
            raise TunnelBuildError(
                "INVALID_ROUTE",
                "Destination NodeID mismatch",
            )

        return await self.build_selected_route(
            selected
        )

    async def build_selected_route(
        self,
        selected: SelectedRoute,
    ) -> Tunnel:
        """Строит туннель по выбранному маршруту."""

        self.cleanup_routes()

        if not isinstance(selected, SelectedRoute):
            raise TunnelBuildError(
                "INVALID_ROUTE",
                "Invalid selected route",
            )

        if selected.source.node_id != self.identity.node_id:
            raise TunnelBuildError(
                "INVALID_ROUTE",
                "Source NodeID mismatch",
            )

        entry = None
        phase = "BUILD"

        deadline = (
            asyncio.get_running_loop().time()
            + self.build_timeout
        )

        try:
            # Фаза 1: создаём подписанный BUILD.
            tunnel, build_payload = create_build_request(
                self.identity,
                selected,
                ttl_seconds=self.ttl_seconds,
            )

            entry = self.storage.add(tunnel)

            self._routes[tunnel.tunnel_id] = selected

            logger.info(
                "event=tunnel_source_build_started "
                "tunnel_id=%s destination=%s "
                "relays=%d hops=%d",
                tunnel.tunnel_id.hex(),
                selected.destination.node_id.hex(),
                tunnel.route.relay_count,
                tunnel.route.hop_count,
            )

            build_response = await self._exchange(
                entry,
                selected,
                MessageType.TUNNEL_BUILD,
                build_payload,
                expected_type=MessageType.TUNNEL_BUILD_OK,
                deadline=deadline,
            )

            confirmations = build_response["confirmations"]

            confirmed_nodes = verify_confirmations(
                confirmations,
                tunnel,
                selected,
                first_hop=1,
            )

            for node_id in confirmed_nodes:
                entry.state_machine.confirm_node(
                    node_id
                )

            if entry.state_machine.pending_confirmations:
                raise TunnelBuildError(
                    "INCOMPLETE_CONFIRMATIONS",
                    "Not all participants confirmed BUILD",
                )

            logger.info(
                "event=tunnel_source_build_confirmed "
                "tunnel_id=%s confirmations=%d",
                tunnel.tunnel_id.hex(),
                len(confirmed_nodes),
            )

            # Фаза 2: отправляем подписанный COMMIT.
            phase = "COMMIT"

            commit_payload = create_commit_request(
                self.identity,
                tunnel,
                selected,
                confirmations,
            )

            await self._exchange(
                entry,
                selected,
                MessageType.TUNNEL_COMMIT,
                commit_payload,
                expected_type=MessageType.TUNNEL_COMMIT_OK,
                deadline=deadline,
            )

            # Отправитель активируется последним.
            self._check_building(entry)

            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(
                    "Tunnel build deadline exceeded"
                )

            active_tunnel = entry.state_machine.activate()

            logger.info(
                "event=tunnel_source_activated "
                "tunnel_id=%s destination=%s",
                active_tunnel.tunnel_id.hex(),
                selected.destination.node_id.hex(),
            )

            return active_tunnel

        except asyncio.CancelledError:
            if entry is not None:
                self._discard_local(
                    entry,
                    "source_build_cancelled",
                )

            raise

        except TunnelBuildError as exc:
            if entry is not None:
                self._discard_local(
                    entry,
                    "source_build_failed",
                )

            logger.warning(
                "event=tunnel_source_build_failed "
                "phase=%s code=%s",
                phase,
                exc.code,
            )

            raise


        except (TimeoutError, RpcResponseTimeout) as exc:

            if entry is not None:
                self._discard_local(

                    entry,

                    "source_build_timeout",

                )

            raise TunnelBuildError(

                f"{phase}_TIMEOUT",

                "Tunnel construction timed out",

            ) from exc

        except (OSError, RpcError) as exc:
            if entry is not None:
                self._discard_local(
                    entry,
                    "source_relay_unavailable",
                )

            raise TunnelBuildError(
                "RELAY_UNAVAILABLE",
                "First relay RPC failed",
                failed_node_id=selected.first_hop.node_id,
            ) from exc

        except (
            BuildProofError,
            BuildRequestError,
            CommitProofError,
            PayloadError,
            TunnelStateError,
            TunnelStorageError,
        ) as exc:
            if entry is not None:
                self._discard_local(
                    entry,
                    "source_validation_failed",
                )

            raise TunnelBuildError(
                "VALIDATION_FAILED",
                "Tunnel construction validation failed",
            ) from exc

        except Exception:
            if entry is not None:
                self._discard_local(
                    entry,
                    "source_unexpected_error",
                )

            logger.exception(
                "event=tunnel_source_unexpected_error "
                "phase=%s",
                phase,
            )

            raise
