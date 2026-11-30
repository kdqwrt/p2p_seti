import secrets

import pytest

from p2p.protocol.codec import (
    ProtocolError,
    encode_frame,
    validate_flags,
)

from p2p.protocol.constants import (
    HEADER_SIZE,
    MessageType,
    FLAG_RESPONSE,
    FLAG_ERROR,
    FLAG_FRAGMENT,
)

from p2p.protocol.frame import Frame
from p2p.transport.stream_decoder import StreamDecoder


TUNNEL_MESSAGE_TYPES = [
    MessageType.TUNNEL_BUILD,
    MessageType.TUNNEL_BUILD_OK,
    MessageType.TUNNEL_BUILD_FAIL,
    MessageType.TUNNEL_DATA,
    MessageType.TUNNEL_ACK,
    MessageType.TUNNEL_CLOSE,
    MessageType.APP_MESSAGE,
    MessageType.APP_ACK,
    MessageType.TUNNEL_COMMIT,
    MessageType.TUNNEL_COMMIT_OK,
]


REQUEST_TYPES = {
    MessageType.TUNNEL_BUILD,
    MessageType.TUNNEL_DATA,
    MessageType.TUNNEL_CLOSE,
    MessageType.APP_MESSAGE,
    MessageType.TUNNEL_COMMIT,
}


RESPONSE_TYPES = {
    MessageType.TUNNEL_BUILD_OK,
    MessageType.TUNNEL_BUILD_FAIL,
    MessageType.TUNNEL_ACK,
    MessageType.APP_ACK,
    MessageType.TUNNEL_COMMIT_OK,
}


EXPECTED_CODES = {
    MessageType.TUNNEL_BUILD: 0x0D,
    MessageType.TUNNEL_BUILD_OK: 0x0E,
    MessageType.TUNNEL_BUILD_FAIL: 0x0F,
    MessageType.TUNNEL_DATA: 0x10,
    MessageType.TUNNEL_ACK: 0x11,
    MessageType.TUNNEL_CLOSE: 0x12,
    MessageType.APP_MESSAGE: 0x13,
    MessageType.APP_ACK: 0x14,
    MessageType.TUNNEL_COMMIT: 0x15,
    MessageType.TUNNEL_COMMIT_OK: 0x16,
}


def expected_flags(message_type):
    if message_type in RESPONSE_TYPES:
        return FLAG_RESPONSE

    return 0


def make_frame(message_type, flags=None):
    if flags is None:
        flags = expected_flags(message_type)

    return Frame(
        version=1,
        message_type=message_type,
        flags=flags,
        request_id=secrets.token_bytes(16),
        payload=b"test-payload",
    )


# ============================================================
# 1. Проверка типов и кодов сообщений — 15 тестов
# ============================================================


def test_all_message_type_codes_are_unique():
    codes = [int(item) for item in MessageType]

    assert len(codes) == len(set(codes))


@pytest.mark.parametrize(
    "message_type, expected_code",
    list(EXPECTED_CODES.items()),
)
def test_tunnel_message_types_have_expected_codes(
    message_type,
    expected_code,
):
    assert int(message_type) == expected_code


def test_tunnel_message_type_count():
    assert len(TUNNEL_MESSAGE_TYPES) == 10


def test_request_type_count():
    assert len(REQUEST_TYPES) == 5


def test_response_type_count():
    assert len(RESPONSE_TYPES) == 5


def test_request_and_response_types_are_disjoint():
    assert REQUEST_TYPES.isdisjoint(RESPONSE_TYPES)

    assert (
        REQUEST_TYPES | RESPONSE_TYPES
        == set(TUNNEL_MESSAGE_TYPES)
    )


# ============================================================
# 2. Проверка формата кадров — 10 тестов
# ============================================================


@pytest.mark.parametrize(
    "message_type",
    TUNNEL_MESSAGE_TYPES,
)
def test_new_message_types_use_existing_frame_format(
    message_type,
):
    frame = make_frame(message_type)

    encoded = encode_frame(
        frame,
        expected_version=1,
        max_payload=65536,
    )

    assert HEADER_SIZE == 24

    assert len(encoded) == (
        HEADER_SIZE + len(frame.payload)
    )

    decoder = StreamDecoder(
        expected_version=1,
        max_payload=65536,
    )

    decoded = decoder.feed_data(encoded)

    assert len(decoded) == 1

    result = decoded[0]

    assert result.version == frame.version
    assert result.message_type == frame.message_type
    assert result.flags == frame.flags
    assert result.request_id == frame.request_id
    assert result.payload == frame.payload


# ============================================================
# 3. Проверка частичной доставки TCP — 10 тестов
# ============================================================


@pytest.mark.parametrize(
    "message_type",
    TUNNEL_MESSAGE_TYPES,
)
def test_tunnel_frame_partial_delivery(message_type):
    frame = make_frame(message_type)

    encoded = encode_frame(
        frame,
        expected_version=1,
        max_payload=65536,
    )

    decoder = StreamDecoder(
        expected_version=1,
        max_payload=65536,
    )

    # Передаём часть заголовка.
    assert decoder.feed_data(encoded[:10]) == []

    # Передаём оставшуюся часть заголовка.
    assert decoder.feed_data(
        encoded[10:HEADER_SIZE]
    ) == []

    # Передаём полезную нагрузку.
    decoded = decoder.feed_data(
        encoded[HEADER_SIZE:]
    )

    assert len(decoded) == 1

    result = decoded[0]

    assert result.message_type == message_type
    assert result.request_id == frame.request_id
    assert result.flags == frame.flags
    assert result.payload == frame.payload


# ============================================================
# 4. Проверка корректных флагов — 10 тестов
# ============================================================


@pytest.mark.parametrize(
    "message_type",
    TUNNEL_MESSAGE_TYPES,
)
def test_tunnel_message_accepts_correct_flags(
    message_type,
):
    flags = expected_flags(message_type)

    validate_flags(message_type, flags)

    frame = make_frame(
        message_type,
        flags=flags,
    )

    encoded = encode_frame(
        frame,
        expected_version=1,
        max_payload=65536,
    )

    assert encoded


# ============================================================
# 5. Проверка неправильных флагов — 10 тестов
# ============================================================


@pytest.mark.parametrize(
    "message_type",
    TUNNEL_MESSAGE_TYPES,
)
def test_tunnel_message_rejects_wrong_response_flag(
    message_type,
):
    if message_type in REQUEST_TYPES:
        wrong_flags = FLAG_RESPONSE
    else:
        wrong_flags = 0

    frame = make_frame(
        message_type,
        flags=wrong_flags,
    )

    with pytest.raises(
        ProtocolError,
        match="Invalid flags",
    ):
        encode_frame(
            frame,
            expected_version=1,
            max_payload=65536,
        )


# ============================================================
# 6. Проверка запрета фрагментации — 10 тестов
# ============================================================


@pytest.mark.parametrize(
    "message_type",
    TUNNEL_MESSAGE_TYPES,
)
def test_tunnel_message_rejects_fragmentation(
    message_type,
):
    flags = (
        expected_flags(message_type)
        | FLAG_FRAGMENT
    )

    frame = make_frame(
        message_type,
        flags=flags,
    )

    with pytest.raises(
        ProtocolError,
        match="fragmentation is not supported",
    ):
        encode_frame(
            frame,
            expected_version=1,
            max_payload=65536,
        )