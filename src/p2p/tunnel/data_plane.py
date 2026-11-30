
from __future__ import annotations

import asyncio
import logging
import math
import secrets

from collections.abc import Awaitable, Callable

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.transport.connection import RpcError

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
    PACKET_ID_SIZE,
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.storage import (
    TunnelStorage,
    TunnelStorageError,
    LocalTunnelEntry,
    TunnelRole,
)

from p2p.tunnel.route_selector import SelectedRoute
from p2p.tunnel.relay import SendCallback


logger = logging.getLogger(__name__)


class TunnelDataError(RuntimeError):
    """Ошибка передачи данных через туннель."""


RouteProvider = Callable[
    [bytes],
    SelectedRoute | None,
]

DeliveryCallback = Callable[
    [LocalTunnelEntry, dict],
    Awaitable[bool],
]


class TunnelDataPlane:
    """Передача данных по активным туннелям."""

    def __init__(
        self,
        *,
        storage: TunnelStorage,
        route_provider: RouteProvider,
        send: SendCallback,
        deliver: DeliveryCallback,
        ack_timeout: float = 5.0,
    ) -> None:

        if not callable(route_provider):
            raise TunnelDataError(
                "Invalid route provider"
            )

        if not callable(send):
            raise TunnelDataError(
                "Invalid send callback"
            )

        if not callable(deliver):
            raise TunnelDataError(
                "Invalid delivery callback"
            )

        if (
            isinstance(ack_timeout, bool)
            or not isinstance(ack_timeout, (int, float))
            or not math.isfinite(ack_timeout)
            or ack_timeout <= 0
        ):
            raise TunnelDataError(
                "Invalid ACK timeout"
            )

        self.storage = storage
        self.route_provider = route_provider
        self.send = send
        self.deliver = deliver
        self.ack_timeout = ack_timeout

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
            "packet_id": payload["packet_id"],
            "accepted": accepted,
        }

        encode_tunnel_message(
            MessageType.TUNNEL_ACK,
            response,
        )

        return MessageType.TUNNEL_ACK, response

    def _check_active(
        self,
        entry: LocalTunnelEntry,
    ) -> None:

        if (
            self.storage.get(entry.tunnel_id)
            is not entry
        ):
            raise TunnelDataError(
                "Local tunnel was removed"
            )

        if not entry.is_active:
            raise TunnelDataError(
                "Tunnel is not active"
            )

    def _get_route(
        self,
        entry: LocalTunnelEntry,
    ) -> SelectedRoute:

        selected = self.route_provider(
            entry.tunnel_id
        )

        if selected is None:
            raise TunnelDataError(
                "Tunnel route is unavailable"
            )

        if selected.route != entry.tunnel.route:
            raise TunnelDataError(
                "Tunnel route mismatch"
            )

        return selected

    def _check_ack(
        self,
        payload: dict,
        response_type: MessageType,
        response: dict,
    ) -> bool:

        if response_type != MessageType.TUNNEL_ACK:
            raise TunnelDataError(
                "Unexpected DATA response type"
            )

        response = self._validate_payload(
            response_type,
            response,
        )

        if response["tunnel_id"] != payload["tunnel_id"]:
            raise TunnelDataError(
                "ACK TunnelID mismatch"
            )

        if response["packet_id"] != payload["packet_id"]:
            raise TunnelDataError(
                "ACK PacketID mismatch"
            )

        return response["accepted"]

    async def _forward(
        self,
        entry: LocalTunnelEntry,
        payload: dict,
    ) -> bool:

        self._check_active(entry)

        direction = payload["direction"]

        next_node_id = entry.outgoing_peer(
            direction
        )

        if next_node_id is None:
            raise TunnelDataError(
                "No outgoing participant"
            )

        selected = self._get_route(entry)

        next_contact = selected.get_contact(
            next_node_id
        )

        if next_contact is None:
            raise TunnelDataError(
                "Next participant contact is missing"
            )

        step = 1 if direction == FORWARD else -1

        next_index = entry.hop_index + step

        nodes = entry.tunnel.route.nodes

        if not 0 <= next_index < len(nodes):
            raise TunnelDataError(
                "Invalid next hop index"
            )

        if nodes[next_index] != next_node_id:
            raise TunnelDataError(
                "Next participant mismatch"
            )

        forwarded = {
            **payload,
            "hop_index": next_index,
        }

        self._validate_payload(
            MessageType.TUNNEL_DATA,
            forwarded,
        )

        timeout = min(
            self.ack_timeout,
            entry.remaining_ttl(),
        )

        if timeout <= 0:
            raise TunnelDataError(
                "Tunnel TTL expired"
            )

        logger.info(
            "event=tunnel_data_forwarded "
            "tunnel_id=%s packet_id=%s "
            "local_node_id=%s next_node_id=%s "
            "direction=%s hop_index=%d size=%d",
            entry.tunnel_id.hex(),
            payload["packet_id"].hex(),
            entry.local_node_id.hex(),
            next_node_id.hex(),
            direction,
            next_index,
            len(payload["ciphertext"]),
        )

        response_type, response = await asyncio.wait_for(
            self.send(
                next_contact,
                MessageType.TUNNEL_DATA,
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

    async def send_data(
        self,
        tunnel_id: bytes,
        ciphertext: bytes,
        *,
        direction: str = FORWARD,
    ) -> bytes:

        try:
            entry = self.storage.require_active(
                tunnel_id
            )

        except TunnelStorageError as exc:
            raise TunnelDataError(
                "Active tunnel is unavailable"
            ) from exc

        if direction == FORWARD:
            required_role = TunnelRole.SOURCE

        elif direction == BACKWARD:
            required_role = TunnelRole.DESTINATION

        else:
            raise TunnelDataError(
                "Invalid tunnel direction"
            )

        if entry.role != required_role:
            raise TunnelDataError(
                "Local role cannot initiate this direction"
            )

        packet_id = secrets.token_bytes(
            PACKET_ID_SIZE
        )

        payload = {
            "tunnel_id": tunnel_id,
            "packet_id": packet_id,
            "direction": direction,
            "hop_index": entry.hop_index,
            "ciphertext": ciphertext,
        }

        try:
            payload = self._validate_payload(
                MessageType.TUNNEL_DATA,
                payload,
            )

            accepted = await self._forward(
                entry,
                payload,
            )

        except (
            TimeoutError,
            OSError,
            RpcError,
            PayloadError,
            TunnelStorageError,
        ) as exc:

            raise TunnelDataError(
                "Tunnel DATA transmission failed"
            ) from exc

        if not accepted:
            raise TunnelDataError(
                "Tunnel DATA was rejected"
            )

        logger.info(
            "event=tunnel_data_acknowledged "
            "tunnel_id=%s packet_id=%s direction=%s",
            tunnel_id.hex(),
            packet_id.hex(),
            direction,
        )

        return packet_id

    async def handle_data(
        self,
        payload: dict,
        *,
        peer_node_id: bytes,
    ) -> tuple[MessageType, dict]:

        payload = self._validate_payload(
            MessageType.TUNNEL_DATA,
            payload,
        )

        tunnel_id = payload["tunnel_id"]
        packet_id = payload["packet_id"]
        direction = payload["direction"]

        try:
            entry = self.storage.require_active(
                tunnel_id
            )

            entry.validate_incoming_peer(
                peer_node_id,
                direction,
                payload["hop_index"],
            )

        except TunnelStorageError:

            logger.warning(
                "event=tunnel_data_rejected "
                "tunnel_id=%s packet_id=%s "
                "reason=invalid_local_state_or_peer",
                tunnel_id.hex(),
                packet_id.hex(),
            )

            return self._make_ack(
                payload,
                False,
            )

        logger.info(
            "event=tunnel_data_received "
            "tunnel_id=%s packet_id=%s "
            "local_node_id=%s direction=%s "
            "hop_index=%d",
            tunnel_id.hex(),
            packet_id.hex(),
            entry.local_node_id.hex(),
            direction,
            entry.hop_index,
        )

        try:
            if entry.role == TunnelRole.RELAY:

                accepted = await self._forward(
                    entry,
                    payload,
                )

            else:
                timeout = min(
                    self.ack_timeout,
                    entry.remaining_ttl(),
                )

                if timeout <= 0:
                    raise TunnelDataError(
                        "Tunnel TTL expired"
                    )

                accepted = await asyncio.wait_for(
                    self.deliver(
                        entry,
                        payload,
                    ),
                    timeout=timeout,
                )

                if type(accepted) is not bool:
                    raise TunnelDataError(
                        "Invalid delivery result"
                    )

                self._check_active(entry)

                if accepted:
                    logger.info(
                        "event=tunnel_data_delivered "
                        "tunnel_id=%s packet_id=%s "
                        "local_node_id=%s size=%d",
                        tunnel_id.hex(),
                        packet_id.hex(),
                        entry.local_node_id.hex(),
                        len(payload["ciphertext"]),
                    )

            return self._make_ack(
                payload,
                accepted,
            )

        except (
            TimeoutError,
            OSError,
            RpcError,
            PayloadError,
            TunnelStorageError,
            TunnelDataError,
        ):

            logger.warning(
                "event=tunnel_data_failed "
                "tunnel_id=%s packet_id=%s",
                tunnel_id.hex(),
                packet_id.hex(),
            )

            return self._make_ack(
                payload,
                False,
            )
