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





def validate_flags(message_type: MessageType, flags: int) -> None:
    if type(flags) is not int or not 0 <= flags <= 0xFFFF:
        raise ProtocolError("Invalid flags value")

    if flags & FLAG_FRAGMENT:
        raise ProtocolError("Frame fragmentation is not supported")

    if flags & FLAG_RESERVED_MASK:
        raise ProtocolError("Reserved flags must be zero")

    response_types = {
        MessageType.PONG,
        MessageType.FIND_NODE_RESPONSE,
        MessageType.STORE_RESPONSE,
        MessageType.FIND_VALUE_RESPONSE,
        MessageType.STORE_ALIAS_RESPONSE,
        MessageType.FIND_ALIAS_RESPONSE,

        # Ответы туннельного протокола.
        MessageType.TUNNEL_BUILD_OK,
        MessageType.TUNNEL_BUILD_FAIL,
        MessageType.TUNNEL_ACK,
        MessageType.APP_ACK,
        MessageType.TUNNEL_COMMIT_OK,

        MessageType.TUNNEL_HEALTH_ACK,
        MessageType.TUNNEL_CLOSE_ACK,
    }

    request_types = {
        MessageType.PING,
        MessageType.FIND_NODE_REQUEST,
        MessageType.STORE_REQUEST,
        MessageType.FIND_VALUE_REQUEST,
        MessageType.STORE_ALIAS_REQUEST,
        MessageType.FIND_ALIAS_REQUEST,

        # Запросы туннельного протокола.
        MessageType.TUNNEL_BUILD,
        MessageType.TUNNEL_DATA,
        MessageType.TUNNEL_CLOSE,
        MessageType.APP_MESSAGE,
        MessageType.TUNNEL_COMMIT,
        MessageType.TUNNEL_HEALTH_CHECK,
    }

    if message_type in request_types:
        expected_flags = 0

    elif message_type in response_types:
        expected_flags = FLAG_RESPONSE

    elif message_type == MessageType.ERROR:
        expected_flags = FLAG_RESPONSE | FLAG_ERROR

    else:
        raise ProtocolError("Unknown message type")

    if flags != expected_flags:
        raise ProtocolError(
            f"Invalid flags for {message_type.name}: "
            f"expected 0x{expected_flags:04X}, "
            f"received 0x{flags:04X}"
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