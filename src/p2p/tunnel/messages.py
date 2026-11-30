from __future__ import annotations

from p2p.protocol.constants import (
    MAX_FRAME_PAYLOAD,
    MessageType,
)
from p2p.protocol.contact import Contact
from p2p.protocol.payload_codec import (
    PayloadError,
    decode_payload,
    encode_payload,
)
from p2p.tunnel.models import (
    NODE_ID_SIZE,
    TUNNEL_ID_SIZE,
    TunnelRoute,
    TunnelValidationError,
)


MESSAGE_ID_SIZE = 16
PACKET_ID_SIZE = 16
SIGNATURE_SIZE = 64

MAX_ROUTE_HOPS = 255
MAX_TTL_SECONDS = 0xFFFFFFFF
MAX_TIMESTAMP_MS = 0xFFFFFFFFFFFFFFFF

MAX_CIPHERTEXT_SIZE = 60000
MAX_APP_MESSAGE_SIZE = 48000

MAX_ERROR_CODE_LENGTH = 64
MAX_REASON_LENGTH = 256

FORWARD = "forward"
BACKWARD = "backward"


TUNNEL_FIELDS = {
    MessageType.TUNNEL_BUILD: {
        "tunnel_id",
        "route",
        "ttl_seconds",
        "hop_index",
        "created_at_ms",
        "source_signature",
    },

    MessageType.TUNNEL_BUILD_OK: {
        "tunnel_id",
        "confirmations",
    },

    MessageType.TUNNEL_BUILD_FAIL: {
        "tunnel_id",
        "failed_node_id",
        "code",
        "reason",
    },

    MessageType.TUNNEL_DATA: {
        "tunnel_id",
        "packet_id",
        "direction",
        "hop_index",
        "ciphertext",
    },

    MessageType.TUNNEL_ACK: {
        "tunnel_id",
        "packet_id",
        "accepted",
    },

    MessageType.TUNNEL_CLOSE: {
        "tunnel_id",
        "hop_index",
        "reason",
    },

    MessageType.APP_MESSAGE: {
        "message_id",
        "sender_node_id",
        "recipient_node_id",
        "timestamp_ms",
        "content",
    },

    MessageType.APP_ACK: {
        "message_id",
        "sender_node_id",
        "recipient_node_id",
        "timestamp_ms",
    },
    MessageType.TUNNEL_COMMIT: {
        "tunnel_id",
        "hop_index",
        "confirmations",
        "source_signature",
    },
    MessageType.TUNNEL_COMMIT_OK: {
        "tunnel_id",
    },
    MessageType.TUNNEL_HEALTH_CHECK: {
        "tunnel_id",
        "probe_id",
        "hop_index",
    },

    MessageType.TUNNEL_HEALTH_ACK: {
        "tunnel_id",
        "probe_id",
        "accepted",
    },
    MessageType.TUNNEL_CLOSE_ACK: {
        "tunnel_id",
        "accepted",
    },
}


def _check_fields(
    payload: dict,
    expected: set[str],
) -> None:
    if not isinstance(payload, dict):
        raise PayloadError(
            "Tunnel payload must be a map"
        )

    if set(payload) != expected:
        raise PayloadError(
            "Invalid tunnel message fields"
        )


def _check_bytes(
    value,
    field_name: str,
    size: int,
) -> None:
    if (
        not isinstance(value, bytes)
        or len(value) != size
    ):
        raise PayloadError(
            f"{field_name} must be {size} bytes"
        )


def _check_integer(
    value,
    field_name: str,
    minimum: int,
    maximum: int,
) -> None:
    if type(value) is not int:
        raise PayloadError(
            f"{field_name} must be an integer"
        )

    if not minimum <= value <= maximum:
        raise PayloadError(
            f"{field_name} is out of range"
        )


def _check_text(
    value,
    field_name: str,
    max_length: int,
) -> None:
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > max_length
    ):
        raise PayloadError(
            f"{field_name} has invalid length or type"
        )

    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise PayloadError(
            f"{field_name} contains invalid Unicode"
        ) from exc


def _check_binary_content(
    value,
    field_name: str,
    max_length: int,
) -> None:
    if not isinstance(value, bytes):
        raise PayloadError(
            f"{field_name} must be bytes"
        )

    if not 1 <= len(value) <= max_length:
        raise PayloadError(
            f"{field_name} has invalid size"
        )


def _check_node_id(
    value,
    field_name: str,
) -> None:
    _check_bytes(
        value,
        field_name,
        NODE_ID_SIZE,
    )


def _check_tunnel_id(value) -> None:
    _check_bytes(
        value,
        "tunnel_id",
        TUNNEL_ID_SIZE,
    )


def _check_packet_id(value) -> None:
    _check_bytes(
        value,
        "packet_id",
        PACKET_ID_SIZE,
    )


def _check_message_id(value) -> None:
    _check_bytes(
        value,
        "message_id",
        MESSAGE_ID_SIZE,
    )


def _check_hop_index(value) -> None:
    _check_integer(
        value,
        "hop_index",
        0,
        MAX_ROUTE_HOPS,
    )


def _check_timestamp(value) -> None:
    _check_integer(
        value,
        "timestamp_ms",
        0,
        MAX_TIMESTAMP_MS,
    )


def _check_direction(value) -> None:
    if value not in (FORWARD, BACKWARD):
        raise PayloadError(
            "Invalid tunnel direction"
        )


def _decode_route(
    raw_route,
) -> list[Contact]:
    if not isinstance(raw_route, list):
        raise PayloadError(
            "Route must be a list"
        )

    if not 5 <= len(raw_route) <= MAX_ROUTE_HOPS + 1:
        raise PayloadError(
            "Invalid route length"
        )

    contacts = [
        Contact.from_dict(item)
        for item in raw_route
    ]

    try:
        TunnelRoute(
            source_node_id=contacts[0].node_id,
            relay_node_ids=tuple(
                contact.node_id
                for contact in contacts[1:-1]
            ),
            destination_node_id=contacts[-1].node_id,
            max_hops=MAX_ROUTE_HOPS,
        )

    except TunnelValidationError as exc:
        raise PayloadError(
            f"Invalid tunnel route: {exc}"
        ) from exc

    return contacts


def _check_confirmations(value) -> None:
    """Проверяет структуру подписанных подтверждений."""

    if not isinstance(value, list):
        raise PayloadError(
            "confirmations must be a list"
        )

    if not 1 <= len(value) <= MAX_ROUTE_HOPS:
        raise PayloadError(
            "Invalid number of confirmations"
        )

    seen_nodes = set()
    seen_indexes = set()
    previous_index = None

    for confirmation in value:
        _check_fields(
            confirmation,
            {
                "node_id",
                "hop_index",
                "signature",
            },
        )

        node_id = confirmation["node_id"]
        hop_index = confirmation["hop_index"]

        _check_node_id(
            node_id,
            "confirmed_node_id",
        )

        _check_integer(
            hop_index,
            "hop_index",
            1,
            MAX_ROUTE_HOPS,
        )

        _check_bytes(
            confirmation["signature"],
            "signature",
            SIGNATURE_SIZE,
        )

        if node_id in seen_nodes:
            raise PayloadError(
                "Duplicate confirmed nodes"
            )

        if hop_index in seen_indexes:
            raise PayloadError(
                "Duplicate confirmation hop_index"
            )

        if (
            previous_index is not None
            and hop_index != previous_index + 1
        ):
            raise PayloadError(
                "Invalid confirmation order"
            )

        seen_nodes.add(node_id)
        seen_indexes.add(hop_index)
        previous_index = hop_index


def _check_app_participants(
    payload: dict,
) -> None:
    _check_node_id(
        payload["sender_node_id"],
        "sender_node_id",
    )

    _check_node_id(
        payload["recipient_node_id"],
        "recipient_node_id",
    )

    if (
        payload["sender_node_id"]
        == payload["recipient_node_id"]
    ):
        raise PayloadError(
            "Sender and recipient must be different"
        )


def _validate_payload(
    message_type: MessageType,
    payload: dict,
) -> dict:
    if (
        not isinstance(message_type, MessageType)
        or message_type not in TUNNEL_FIELDS
    ):
        raise PayloadError(
            "Unsupported tunnel message type"
        )

    _check_fields(
        payload,
        TUNNEL_FIELDS[message_type],
    )

    result = dict(payload)

    if "tunnel_id" in payload:
        _check_tunnel_id(
            payload["tunnel_id"]
        )

    if "packet_id" in payload:
        _check_packet_id(
            payload["packet_id"]
        )

    if "probe_id" in payload:
        _check_bytes(
            payload["probe_id"],
            "probe_id",
            16,
        )

    if "message_id" in payload:
        _check_message_id(
            payload["message_id"]
        )

    if "hop_index" in payload:
        _check_hop_index(
            payload["hop_index"]
        )

    if "timestamp_ms" in payload:
        _check_timestamp(
            payload["timestamp_ms"]
        )

    if message_type == MessageType.TUNNEL_BUILD:
        contacts = _decode_route(
            payload["route"]
        )

        _check_integer(
            payload["ttl_seconds"],
            "ttl_seconds",
            1,
            MAX_TTL_SECONDS,
        )

        _check_integer(
            payload["created_at_ms"],
            "created_at_ms",
            1,
            MAX_TIMESTAMP_MS,
        )

        _check_bytes(
            payload["source_signature"],
            "source_signature",
            SIGNATURE_SIZE,
        )

        if not 1 <= payload["hop_index"] < len(contacts):
            raise PayloadError(
                "Invalid BUILD hop_index"
            )

        result["route"] = contacts

    elif message_type == MessageType.TUNNEL_BUILD_OK:
        _check_confirmations(
            payload["confirmations"]
        )

    elif message_type == MessageType.TUNNEL_BUILD_FAIL:
        _check_node_id(
            payload["failed_node_id"],
            "failed_node_id",
        )

        _check_text(
            payload["code"],
            "code",
            MAX_ERROR_CODE_LENGTH,
        )

        _check_text(
            payload["reason"],
            "reason",
            MAX_REASON_LENGTH,
        )

    elif message_type == MessageType.TUNNEL_DATA:
        _check_direction(
            payload["direction"]
        )

        _check_binary_content(
            payload["ciphertext"],
            "ciphertext",
            MAX_CIPHERTEXT_SIZE,
        )

    elif message_type == MessageType.TUNNEL_ACK:
        if type(payload["accepted"]) is not bool:
            raise PayloadError(
                "accepted must be boolean"
            )

    elif message_type == MessageType.TUNNEL_CLOSE:
        _check_text(
            payload["reason"],
            "reason",
            MAX_REASON_LENGTH,
        )

        if payload["hop_index"] == 0:
            raise PayloadError(
                "Invalid CLOSE hop_index"
            )

    elif message_type == MessageType.APP_MESSAGE:
        _check_app_participants(payload)

        _check_binary_content(
            payload["content"],
            "content",
            MAX_APP_MESSAGE_SIZE,
        )


    elif message_type == MessageType.APP_ACK:

        _check_app_participants(payload)


    elif message_type == MessageType.TUNNEL_COMMIT:

        _check_confirmations(

            payload["confirmations"]

        )

        _check_bytes(

            payload["source_signature"],

            "source_signature",

            SIGNATURE_SIZE,

        )

        confirmations = payload["confirmations"]

        if len(confirmations) < 4:
            raise PayloadError(

                "Incomplete COMMIT confirmation chain"

            )

        if confirmations[0]["hop_index"] != 1:
            raise PayloadError(

                "COMMIT confirmations must start at hop 1"

            )

        if not 1 <= payload["hop_index"] <= len(confirmations):
            raise PayloadError(

                "Invalid COMMIT hop_index"

            )



    elif message_type == MessageType.TUNNEL_COMMIT_OK:

        pass


    elif message_type == MessageType.TUNNEL_HEALTH_CHECK:

        if payload["hop_index"] == 0:
            raise PayloadError(

                "Invalid HEALTH_CHECK hop_index"

            )


    elif message_type == MessageType.TUNNEL_HEALTH_ACK:

        if type(payload["accepted"]) is not bool:
            raise PayloadError(

                "accepted must be boolean"

            )


    elif message_type == MessageType.TUNNEL_CLOSE_ACK:

        if type(payload["accepted"]) is not bool:
            raise PayloadError(

                "accepted must be boolean"

            )

    return result


def encode_tunnel_message(
    message_type: MessageType,
    payload: dict,
) -> bytes:
    """Сериализует и проверяет сообщение."""

    if not isinstance(payload, dict):
        raise PayloadError(
            "Tunnel payload must be a map"
        )

    wire_payload = dict(payload)

    if message_type == MessageType.TUNNEL_BUILD:
        route = wire_payload.get("route")

        if not isinstance(route, (list, tuple)):
            raise PayloadError(
                "Route must contain Contact objects"
            )

        if not 5 <= len(route) <= MAX_ROUTE_HOPS + 1:
            raise PayloadError(
                "Invalid route length"
            )

        if not all(
            isinstance(contact, Contact)
            for contact in route
        ):
            raise PayloadError(
                "Route must contain Contact objects"
            )

        wire_payload["route"] = [
            contact.to_dict()
            for contact in route
        ]

    _validate_payload(
        message_type,
        wire_payload,
    )

    encoded = encode_payload(wire_payload)

    if len(encoded) > MAX_FRAME_PAYLOAD:
        raise PayloadError(
            "Tunnel payload exceeds frame limit"
        )

    return encoded


def decode_tunnel_message(
    message_type: MessageType,
    data: bytes,
) -> dict:
    """Декодирует и проверяет сообщение."""

    if not isinstance(data, bytes):
        raise PayloadError(
            "Encoded message must be bytes"
        )

    if not 1 <= len(data) <= MAX_FRAME_PAYLOAD:
        raise PayloadError(
            "Invalid tunnel payload size"
        )

    payload = decode_payload(data)

    return _validate_payload(
        message_type,
        payload,
    )
