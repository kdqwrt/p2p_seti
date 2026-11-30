from __future__ import annotations

import asyncio
import logging
import math

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.transport.connection import RpcError

from p2p.tunnel.models import TunnelState

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.storage import (
    LocalTunnelEntry,
    TunnelStorage,
    TunnelRole,
    TunnelStorageError,
)

from p2p.tunnel.data_plane import RouteProvider
from p2p.tunnel.relay import SendCallback


logger = logging.getLogger(__name__)


class TunnelCloseError(RuntimeError):
    """Ошибка закрытия туннеля."""


class TunnelCloser:
    """Сетевое и локальное закрытие туннелей."""

    def __init__(
        self,
        *,
        storage: TunnelStorage,
        route_provider: RouteProvider,
        send: SendCallback,
        timeout: float = 5.0,
    ) -> None:

        if not callable(route_provider):
            raise TunnelCloseError(
                "Invalid route provider"
            )

        if not callable(send):
            raise TunnelCloseError(
                "Invalid send callback"
            )

        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise TunnelCloseError(
                "Invalid close timeout"
            )

        self.storage = storage
        self.route_provider = route_provider
        self.send = send
        self.timeout = timeout

        self._closing: set[bytes] = set()

    @staticmethod
    def _validate_payload(
        message_type: MessageType,
        payload: dict,
    ) -> dict:

        return decode_tunnel_message(
            message_type,
            encode_tunnel_message(
                message_type,
                payload,
            ),
        )

    @staticmethod
    def _make_ack(
        tunnel_id: bytes,
        accepted: bool,
    ) -> tuple[MessageType, dict]:

        payload = {
            "tunnel_id": tunnel_id,
            "accepted": accepted,
        }

        encode_tunnel_message(
            MessageType.TUNNEL_CLOSE_ACK,
            payload,
        )

        return (
            MessageType.TUNNEL_CLOSE_ACK,
            payload,
        )

    def _finish_local(
        self,
        entry: LocalTunnelEntry,
        reason: str,
    ) -> None:

        if (
            self.storage.get(entry.tunnel_id)
            is not entry
        ):
            return

        machine = entry.state_machine

        if machine.state in (
            TunnelState.BUILDING,
            TunnelState.ACTIVE,
            TunnelState.DEGRADED,
        ):
            machine.begin_close(reason)

        if machine.state == TunnelState.CLOSING:
            machine.finish_close(reason)

        if machine.state == TunnelState.DEAD:

            self.storage.remove(
                entry.tunnel_id
            )

        logger.info(
            "event=tunnel_close_local "
            "tunnel_id=%s local_node_id=%s",
            entry.tunnel_id.hex(),
            entry.local_node_id.hex(),
        )

    async def _forward(
        self,
        entry: LocalTunnelEntry,
        selected,
        reason: str,
    ) -> bool:

        if entry.role == TunnelRole.DESTINATION:
            return True

        if selected is None:
            return False

        if selected.route != entry.tunnel.route:
            return False

        next_contact = selected.get_contact(
            entry.next_hop
        )

        if next_contact is None:
            return False

        payload = {
            "tunnel_id": entry.tunnel_id,
            "hop_index": entry.hop_index + 1,
            "reason": reason,
        }

        self._validate_payload(
            MessageType.TUNNEL_CLOSE,
            payload,
        )

        try:

            response_type, response = (
                await asyncio.wait_for(
                    self.send(
                        next_contact,
                        MessageType.TUNNEL_CLOSE,
                        payload,
                    ),
                    timeout=self.timeout,
                )
            )

            if (
                response_type
                != MessageType.TUNNEL_CLOSE_ACK
            ):
                return False

            response = self._validate_payload(
                response_type,
                response,
            )

            if (
                response["tunnel_id"]
                != entry.tunnel_id
            ):
                return False

            return response["accepted"]

        except asyncio.CancelledError:
            raise

        except (
            TimeoutError,
            OSError,
            RpcError,
            PayloadError,
            TunnelStorageError,
        ):

            logger.warning(
                "event=tunnel_close_forward_failed "
                "tunnel_id=%s next_node_id=%s",
                entry.tunnel_id.hex(),
                next_contact.node_id.hex(),
            )

            return False

    async def _close_entry(
        self,
        entry: LocalTunnelEntry,
        reason: str,
    ) -> bool:

        tunnel_id = entry.tunnel_id

        if tunnel_id in self._closing:
            return False

        self._closing.add(tunnel_id)

        try:

            # Сохраняем маршрут до смены состояния.
            selected = self.route_provider(
                tunnel_id
            )

            if entry.state in (
                TunnelState.BUILDING,
                TunnelState.ACTIVE,
                TunnelState.DEGRADED,
            ):

                entry.state_machine.begin_close(
                    reason
                )

            return await self._forward(
                entry,
                selected,
                reason,
            )

        finally:

            # Даже при отказе следующего узла
            # локальное закрытие обязательно.

            self._finish_local(
                entry,
                reason,
            )

            self._closing.discard(
                tunnel_id
            )

    async def close_tunnel(
        self,
        tunnel_id: bytes,
        *,
        reason: str = "close_requested",
    ) -> bool:
        """Инициирует закрытие со стороны источника."""

        entry = self.storage.get(
            tunnel_id
        )

        if entry is None:
            return False

        if entry.role != TunnelRole.SOURCE:
            raise TunnelCloseError(
                "Only source can initiate close"
            )

        self._validate_payload(
            MessageType.TUNNEL_CLOSE,
            {
                "tunnel_id": tunnel_id,
                "hop_index": 1,
                "reason": reason,
            },
        )

        accepted = await self._close_entry(
            entry,
            reason,
        )

        logger.info(
            "event=tunnel_close_completed "
            "tunnel_id=%s remote_confirmed=%s",
            tunnel_id.hex(),
            accepted,
        )

        return accepted

    async def handle_close(
        self,
        payload: dict,
        *,
        peer_node_id: bytes,
    ) -> tuple[MessageType, dict]:
        """Обрабатывает входящую команду закрытия."""

        payload = self._validate_payload(
            MessageType.TUNNEL_CLOSE,
            payload,
        )

        tunnel_id = payload["tunnel_id"]

        entry = self.storage.get(
            tunnel_id
        )

        if entry is None:
            return self._make_ack(
                tunnel_id,
                False,
            )

        # Нельзя использовать validate_incoming_peer:
        # закрывать разрешено и DEGRADED-туннели.

        if (
            entry.role == TunnelRole.SOURCE
            or entry.previous_hop != peer_node_id
            or entry.hop_index != payload["hop_index"]
        ):

            logger.warning(
                "event=tunnel_close_rejected "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )

            return self._make_ack(
                tunnel_id,
                False,
            )

        accepted = await self._close_entry(
            entry,
            "remote_close",
        )

        return self._make_ack(
            tunnel_id,
            accepted,
        )

    def cleanup_expired(
        self,
        now: float | None = None,
    ) -> tuple[bytes, ...]:
        """Удаляет истёкшие и завершённые туннели."""

        self.storage.expire(now)

        removed = []

        for entry in self.storage.entries():

            if entry.tunnel_id in self._closing:
                continue

            if entry.state == TunnelState.CLOSING:

                self._finish_local(
                    entry,
                    "cleanup_completed",
                )

                removed.append(
                    entry.tunnel_id
                )

            elif entry.state == TunnelState.DEAD:

                self.storage.remove(
                    entry.tunnel_id
                )

                removed.append(
                    entry.tunnel_id
                )

        return tuple(removed)