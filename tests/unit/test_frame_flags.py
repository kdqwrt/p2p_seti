
import pytest

from p2p.protocol.codec import (
    ProtocolError,
    decode_header,
    encode_frame,
)
from p2p.protocol.constants import (
    PROTOCOL_VERSION,
    MessageType,
    FLAG_RESPONSE,
    FLAG_ERROR,
    FLAG_FRAGMENT,
)
from p2p.protocol.frame import Frame


def make_frame(message_type, flags):
    return Frame(
        version=PROTOCOL_VERSION,
        message_type=message_type,
        flags=flags,
        request_id=b"\x01" * 16,
        payload=b"test",
    )


@pytest.mark.parametrize(
    "message_type, flags",
    [
        (MessageType.PING, 0),
        (MessageType.PONG, FLAG_RESPONSE),
        (
            MessageType.ERROR,
            FLAG_RESPONSE | FLAG_ERROR,
        ),
        (
            MessageType.FIND_NODE_RESPONSE,
            FLAG_RESPONSE,
        ),
    ],
)
def test_valid_flags(message_type, flags):
    frame = make_frame(message_type, flags)

    encoded = encode_frame(frame)

    decoded = decode_header(encoded[:24])

    assert decoded[1] == message_type
    assert decoded[2] == flags


@pytest.mark.parametrize(
    "message_type, flags",
    [
        (MessageType.PING, FLAG_RESPONSE),
        (MessageType.PING, FLAG_ERROR),
        (MessageType.PONG, FLAG_ERROR),
        (MessageType.ERROR, FLAG_RESPONSE),
        (MessageType.ERROR, FLAG_ERROR),
        (MessageType.PONG, FLAG_FRAGMENT),
        (MessageType.PING, 0x0008),
        (MessageType.PING, 0x8000),
    ],
)
def test_invalid_flags_on_encode(message_type, flags):
    frame = make_frame(message_type, flags)

    with pytest.raises(ProtocolError):
        encode_frame(frame)


@pytest.mark.parametrize(
    "message_type, flags",
    [
        (MessageType.PING, FLAG_RESPONSE),
        (MessageType.PONG, FLAG_ERROR),
        (MessageType.ERROR, FLAG_RESPONSE),
        (MessageType.ERROR, FLAG_ERROR),
        (MessageType.PING, FLAG_FRAGMENT),
        (MessageType.PING, 0x0008),
        (MessageType.PING, 0x8000),
    ],
)
def test_invalid_flags_on_decode(message_type, flags):
    valid_flags = (
        FLAG_RESPONSE | FLAG_ERROR
        if message_type == MessageType.ERROR
        else FLAG_RESPONSE
        if message_type in {
            MessageType.PONG,
            MessageType.FIND_NODE_RESPONSE,
            MessageType.STORE_RESPONSE,
            MessageType.FIND_VALUE_RESPONSE,
            MessageType.STORE_ALIAS_RESPONSE,
            MessageType.FIND_ALIAS_RESPONSE,
        }
        else 0
    )

    frame = make_frame(message_type, valid_flags)

    encoded = bytearray(encode_frame(frame))

    # Поле flags занимает байты 2 и 3.
    encoded[2:4] = flags.to_bytes(
        2,
        byteorder="big",
    )

    with pytest.raises(ProtocolError):
        decode_header(bytes(encoded[:24]))
