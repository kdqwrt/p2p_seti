from __future__ import annotations

import secrets
import time

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.e2e import MAX_E2E_PLAINTEXT


APP_MESSAGE_TYPES = frozenset({
    MessageType.APP_MESSAGE,
    MessageType.APP_ACK,
})


def encode_app_message(
    message_type: MessageType,
    payload: dict,
) -> bytes:
    """Формирует прикладное сообщение для E2E."""

    if (
        not isinstance(message_type, MessageType)
        or message_type not in APP_MESSAGE_TYPES
    ):
        raise PayloadError(
            "Unsupported application message type"
        )

    encoded = encode_tunnel_message(
        message_type,
        payload,
    )

    result = bytes([message_type.value]) + encoded

    if len(result) > MAX_E2E_PLAINTEXT:
        raise PayloadError(
            "Application message exceeds E2E limit"
        )

    return result


def decode_app_message(
    data: bytes,
) -> tuple[MessageType, dict]:
    """Декодирует расшифрованное E2E-сообщение."""

    if not isinstance(data, bytes):
        raise PayloadError(
            "Application message must be bytes"
        )

    if not 2 <= len(data) <= MAX_E2E_PLAINTEXT:
        raise PayloadError(
            "Invalid application message size"
        )

    try:
        message_type = MessageType(data[0])

    except ValueError as exc:
        raise PayloadError(
            "Unknown application message type"
        ) from exc

    if message_type not in APP_MESSAGE_TYPES:
        raise PayloadError(
            "Unsupported application message type"
        )

    payload = decode_tunnel_message(
        message_type,
        data[1:],
    )

    return message_type, payload


def create_app_message(
    *,
    sender_node_id: bytes,
    recipient_node_id: bytes,
    content: bytes,
    message_id: bytes | None = None,
    timestamp_ms: int | None = None,
) -> dict:
    """Создаёт прикладное сообщение."""

    if message_id is None:
        message_id = secrets.token_bytes(16)

    if timestamp_ms is None:
        timestamp_ms = int(time.time() * 1000)

    payload = {
        "message_id": message_id,
        "sender_node_id": sender_node_id,
        "recipient_node_id": recipient_node_id,
        "timestamp_ms": timestamp_ms,
        "content": content,
    }

    encode_app_message(
        MessageType.APP_MESSAGE,
        payload,
    )

    return payload


def create_app_ack(
    message: dict,
    *,
    timestamp_ms: int | None = None,
) -> dict:
    """Создаёт подтверждение прикладного сообщения."""

    encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    if timestamp_ms is None:
        timestamp_ms = int(time.time() * 1000)

    payload = {
        "message_id": message["message_id"],
        "sender_node_id": message["recipient_node_id"],
        "recipient_node_id": message["sender_node_id"],
        "timestamp_ms": timestamp_ms,
    }

    encode_app_message(
        MessageType.APP_ACK,
        payload,
    )

    return payload


def validate_app_ack(
    message: dict,
    ack: dict,
) -> None:
    """Проверяет соответствие ACK исходному сообщению."""

    encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    encode_app_message(
        MessageType.APP_ACK,
        ack,
    )

    if ack["message_id"] != message["message_id"]:
        raise PayloadError(
            "APP_ACK MessageID mismatch"
        )

    if ack["sender_node_id"] != message["recipient_node_id"]:
        raise PayloadError(
            "APP_ACK sender mismatch"
        )

    if ack["recipient_node_id"] != message["sender_node_id"]:
        raise PayloadError(
            "APP_ACK recipient mismatch"
        )