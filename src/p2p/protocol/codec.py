import struct


from .constants import (
    HEADER_SIZE,
    MAX_FRAME_PAYLOAD,
    PROTOCOL_VERSION,
    MessageType,
    FLAG_RESPONSE,
    FLAG_ERROR,
    FLAG_FRAGMENT,
    FLAG_RESERVED_MASK,
)

from .frame import Frame


HEADER_STRUCT = struct.Struct("!BBH16sI")


class ProtocolError(Exception):
    """Ошибка протокола передачи данных."""



def validate_flags(
    message_type: MessageType,
    flags: int,
) -> None:
    """
    Проверяет флаги заголовка Frame.

    flags=0 временно разрешён для совместимости
    с существующими сообщениями протокола.
    """

    if not isinstance(flags, int) or not 0 <= flags <= 0xFFFF:
        raise ProtocolError("Invalid flags value")

    if flags & FLAG_FRAGMENT:
        raise ProtocolError(
            "Frame fragmentation is not supported"
        )

    if flags & FLAG_RESERVED_MASK:
        raise ProtocolError(
            "Reserved flags must be zero"
        )

    response_types = {
        MessageType.PONG,
        MessageType.FIND_NODE_RESPONSE,
        MessageType.STORE_RESPONSE,
        MessageType.FIND_VALUE_RESPONSE,
        MessageType.STORE_ALIAS_RESPONSE,
        MessageType.FIND_ALIAS_RESPONSE,
        MessageType.ERROR,
    }

    is_response = message_type in response_types

    # Совместимость с текущими сообщениями.
    if flags == 0:
        return

    # Флаг ответа недопустим для запросов.
    if flags & FLAG_RESPONSE and not is_response:
        raise ProtocolError(
            "Response flag is invalid for request"
        )

    # Сообщения-ответы должны иметь RESPONSE,
    # если используются ненулевые флаги.
    if is_response and not (flags & FLAG_RESPONSE):
        raise ProtocolError(
            "Response flag is required"
        )

    # ERROR допускается только для MessageType.ERROR.
    if flags & FLAG_ERROR:
        if message_type != MessageType.ERROR:
            raise ProtocolError(
                "Error flag is invalid for this message type"
            )

    # Для ERROR при ненулевых флагах
    # должны присутствовать оба признака.
    if message_type == MessageType.ERROR:
        if flags != (FLAG_RESPONSE | FLAG_ERROR):
            raise ProtocolError(
                "ERROR requires RESPONSE and ERROR flags"
            )


def encode_frame(
    frame: Frame,
    expected_version: int = PROTOCOL_VERSION,
    max_payload: int = MAX_FRAME_PAYLOAD,
) -> bytes:
    payload_length = len(frame.payload)

    if frame.version != expected_version:
        raise ProtocolError(
            f"Unsupported protocol version: {frame.version}"
        )

    if payload_length > max_payload:
        raise ProtocolError(
            f"Payload is too large: {payload_length} bytes"
        )

    validate_flags(frame.message_type, frame.flags)
    header = HEADER_STRUCT.pack(
        frame.version,
        int(frame.message_type),
        frame.flags,
        frame.request_id,
        payload_length,
    )

    return header + frame.payload

def decode_header(
    header: bytes,
    expected_version: int = PROTOCOL_VERSION,
    max_payload: int = MAX_FRAME_PAYLOAD,
) -> tuple[int, MessageType, int, bytes, int]:

    if len(header) != HEADER_SIZE:
        raise ProtocolError(
            f"Invalid header size: expected {HEADER_SIZE}, got {len(header)}"
        )

    (
        version,
        message_type_raw,
        flags,
        request_id,
        payload_length,
    ) = HEADER_STRUCT.unpack(header)

    if version != expected_version:
        raise ProtocolError(
            f"Unsupported protocol version: {version}"
        )

    if payload_length > max_payload:
        raise ProtocolError(
            f"Payload is too large: {payload_length} bytes"
        )

    try:
        message_type = MessageType(message_type_raw)

    except ValueError as exc:
        raise ProtocolError(
            f"Unknown message type: {message_type_raw}"
        ) from exc

    validate_flags(message_type, flags)

    return (
        version,
        message_type,
        flags,
        request_id,
        payload_length,
    )