from __future__ import annotations

import asyncio
import logging
import math
import secrets

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.transport.connection import RpcError

from p2p.tunnel.messages import (
    FORWARD,
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.storage import (
    TunnelStorage,
    TunnelStorageError,
    LocalTunnelEntry,
    TunnelRole,
)

from p2p.tunnel.data_plane import RouteProvider
from p2p.tunnel.relay import SendCallback


logger = logging.getLogger(__name__)


class TunnelHealthError(RuntimeError):
    """Ошибка проверки работоспособности туннеля."""


class TunnelHealthChecker:
    """Проверяет доступность всей цепочки туннеля."""

    def __init__(
        self,
        *,
        storage: TunnelStorage,
        route_provider: RouteProvider,
        send: SendCallback,
        timeout: float = 5.0,
    ) -> None:

        if not callable(route_provider):
            raise TunnelHealthError(
                "Invalid route provider"
            )

        if not callable(send):
            raise TunnelHealthError(
                "Invalid send callback"
            )

        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise TunnelHealthError(
                "Invalid health check timeout"
            )

        self.storage = storage
        self.route_provider = route_provider
        self.send = send
        self.timeout = timeout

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
        payload: dict,
        accepted: bool,
    ) -> tuple[MessageType, dict]:

        response = {
            "tunnel_id": payload["tunnel_id"],
            "probe_id": payload["probe_id"],
            "accepted": accepted,
        }

        encode_tunnel_message(
            MessageType.TUNNEL_HEALTH_ACK,
            response,
        )

        return (
            MessageType.TUNNEL_HEALTH_ACK,
            response,
        )

    def _check_active(
        self,
        entry: LocalTunnelEntry,
    ) -> None:

        if (
            self.storage.get(entry.tunnel_id)
            is not entry
        ):
            raise TunnelHealthError(
                "Local tunnel was removed"
            )

        if not entry.is_active:
            raise TunnelHealthError(
                "Tunnel is not active"
            )

    def _check_ack(
        self,
        payload: dict,
        response_type: MessageType,
        response: dict,
    ) -> bool:

        if (
            response_type
            != MessageType.TUNNEL_HEALTH_ACK
        ):
            raise TunnelHealthError(
                "Unexpected health response type"
            )

        response = self._validate_payload(
            response_type,
            response,
        )

        if (
            response["tunnel_id"]
            != payload["tunnel_id"]
        ):
            raise TunnelHealthError(
                "Health ACK TunnelID mismatch"
            )

        if (
            response["probe_id"]
            != payload["probe_id"]
        ):
            raise TunnelHealthError(
                "Health ACK ProbeID mismatch"
            )

        return response["accepted"]

    async def _forward(
        self,
        entry: LocalTunnelEntry,
        payload: dict,
    ) -> bool:

        self._check_active(entry)

        selected = self.route_provider(
            entry.tunnel_id
        )

        if selected is None:
            raise TunnelHealthError(
                "Tunnel route is unavailable"
            )

        if selected.route != entry.tunnel.route:
            raise TunnelHealthError(
                "Tunnel route mismatch"
            )

        next_node_id = entry.next_hop

        if next_node_id is None:
            raise TunnelHealthError(
                "Next participant is missing"
            )

        next_contact = selected.get_contact(
            next_node_id
        )

        if next_contact is None:
            raise TunnelHealthError(
                "Next participant contact is missing"
            )

        next_index = entry.hop_index + 1

        nodes = entry.tunnel.route.nodes

        if not 0 <= next_index < len(nodes):
            raise TunnelHealthError(
                "Invalid next hop index"
            )

        if nodes[next_index] != next_node_id:
            raise TunnelHealthError(
                "Next participant mismatch"
            )

        forwarded = {
            **payload,
            "hop_index": next_index,
        }

        self._validate_payload(
            MessageType.TUNNEL_HEALTH_CHECK,
            forwarded,
        )

        timeout = min(
            self.timeout,
            entry.remaining_ttl(),
        )

        if timeout <= 0:
            raise TunnelHealthError(
                "Tunnel TTL expired"
            )

        logger.debug(
            "event=tunnel_health_forwarded "
            "tunnel_id=%s probe_id=%s "
            "local_node_id=%s next_node_id=%s "
            "hop_index=%d",
            entry.tunnel_id.hex(),
            payload["probe_id"].hex(),
            entry.local_node_id.hex(),
            next_node_id.hex(),
            next_index,
        )

        response_type, response = await asyncio.wait_for(
            self.send(
                next_contact,
                MessageType.TUNNEL_HEALTH_CHECK,
                forwarded,
            ),
            timeout=timeout,
        )

        self._check_active(entry)

        return self._check_ack(
            forwarded,
            response_type,
            response,
        )

    async def check(
        self,
        tunnel_id: bytes,
    ) -> bool:
        """Запускает проверку со стороны источника."""

        try:
            entry = self.storage.require_active(
                tunnel_id
            )

        except TunnelStorageError:
            return False

        if entry.role != TunnelRole.SOURCE:
            raise TunnelHealthError(
                "Only source can initiate health check"
            )

        probe_id = secrets.token_bytes(16)

        payload = {
            "tunnel_id": tunnel_id,
            "probe_id": probe_id,
            "hop_index": 1,
        }

        logger.debug(
            "event=tunnel_health_started "
            "tunnel_id=%s probe_id=%s",
            tunnel_id.hex(),
            probe_id.hex(),
        )

        try:
            accepted = await self._forward(
                entry,
                payload,
            )

        except asyncio.CancelledError:
            raise

        except (
            TimeoutError,
            OSError,
            RpcError,
            PayloadError,
            TunnelStorageError,
            TunnelHealthError,
        ):
            accepted = False

        if accepted:
            logger.debug(
                "event=tunnel_health_success "
                "tunnel_id=%s probe_id=%s",
                tunnel_id.hex(),
                probe_id.hex(),
            )

        else:
            logger.warning(
                "event=tunnel_health_failed "
                "tunnel_id=%s probe_id=%s",
                tunnel_id.hex(),
                probe_id.hex(),
            )

        return accepted

    async def handle_check(
        self,
        payload: dict,
        *,
        peer_node_id: bytes,
    ) -> tuple[MessageType, dict]:
        """Обрабатывает входящую проверку."""

        payload = self._validate_payload(
            MessageType.TUNNEL_HEALTH_CHECK,
            payload,
        )

        tunnel_id = payload["tunnel_id"]

        try:
            entry = self.storage.require_active(
                tunnel_id
            )

            entry.validate_incoming_peer(
                peer_node_id,
                FORWARD,
                payload["hop_index"],
            )

            if entry.role == TunnelRole.SOURCE:
                raise TunnelHealthError(
                    "Source cannot receive forward probe"
                )

            logger.debug(
                "event=tunnel_health_received "
                "tunnel_id=%s probe_id=%s "
                "local_node_id=%s hop_index=%d",
                tunnel_id.hex(),
                payload["probe_id"].hex(),
                entry.local_node_id.hex(),
                entry.hop_index,
            )

            if entry.role == TunnelRole.RELAY:

                accepted = await self._forward(
                    entry,
                    payload,
                )

            else:
                self._check_active(entry)

                accepted = True

            return self._make_ack(
                payload,
                accepted,
            )

        except asyncio.CancelledError:
            raise

        except (
            TimeoutError,
            OSError,
            RpcError,
            PayloadError,
            TunnelStorageError,
            TunnelHealthError,
        ):

            logger.warning(
                "event=tunnel_health_rejected "
                "tunnel_id=%s probe_id=%s",
                tunnel_id.hex(),
                payload["probe_id"].hex(),
            )

            return self._make_ack(
                payload,
                False,
            )