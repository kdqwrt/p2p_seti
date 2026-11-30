import pytest

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.tunnel.app_messages import (
    create_app_message,
    create_app_ack,
    encode_app_message,
    decode_app_message,
    validate_app_ack,
)


SOURCE = b"\x01" * 32
DESTINATION = b"\x02" * 32
OTHER = b"\x03" * 32


@pytest.fixture
def message():
    return create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content="Привет!".encode("utf-8"),
    )


def test_create_app_message(message):
    assert len(message["message_id"]) == 16
    assert message["sender_node_id"] == SOURCE
    assert message["recipient_node_id"] == DESTINATION
    assert message["timestamp_ms"] > 0
    assert message["content"].decode("utf-8") == "Привет!"


def test_unique_message_ids(message):
    second = create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content=message["content"],
    )

    assert second["message_id"] != message["message_id"]


def test_custom_message_id():
    message_id = b"\x05" * 16

    message = create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content=b"hello",
        message_id=message_id,
    )

    assert message["message_id"] == message_id


def test_custom_timestamp():
    message = create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content=b"hello",
        timestamp_ms=123456,
    )

    assert message["timestamp_ms"] == 123456


def test_app_message_roundtrip(message):
    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    message_type, decoded = decode_app_message(encoded)

    assert message_type == MessageType.APP_MESSAGE
    assert decoded == message


def test_create_ack(message):
    ack = create_app_ack(message)

    assert ack["message_id"] == message["message_id"]
    assert ack["sender_node_id"] == DESTINATION
    assert ack["recipient_node_id"] == SOURCE
    assert "content" not in ack


def test_app_ack_roundtrip(message):
    ack = create_app_ack(message)

    encoded = encode_app_message(
        MessageType.APP_ACK,
        ack,
    )

    message_type, decoded = decode_app_message(encoded)

    assert message_type == MessageType.APP_ACK
    assert decoded == ack


def test_valid_ack(message):
    ack = create_app_ack(message)

    validate_app_ack(message, ack)


@pytest.mark.parametrize(
    "field,value",
    [
        ("message_id", b"\xff" * 16),
        ("sender_node_id", OTHER),
        ("recipient_node_id", OTHER),
    ],
    ids=[
        "wrong_message_id",
        "wrong_sender",
        "wrong_recipient",
    ],
)
def test_invalid_ack(message, field, value):
    ack = create_app_ack(message)
    ack[field] = value

    with pytest.raises(PayloadError):
        validate_app_ack(message, ack)


@pytest.mark.parametrize(
    "content",
    [
        b"",
        b"x" * 48001,
        "not bytes",
        None,
    ],
    ids=[
        "empty",
        "oversized",
        "string",
        "none",
    ],
)
def test_invalid_content(content):
    with pytest.raises(PayloadError):
        create_app_message(
            sender_node_id=SOURCE,
            recipient_node_id=DESTINATION,
            content=content,
        )


def test_maximum_content():
    content = b"x" * 48000

    message = create_app_message(
        sender_node_id=SOURCE,
        recipient_node_id=DESTINATION,
        content=content,
    )

    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    _, decoded = decode_app_message(encoded)

    assert decoded["content"] == content


def test_same_sender_and_recipient():
    with pytest.raises(PayloadError):
        create_app_message(
            sender_node_id=SOURCE,
            recipient_node_id=SOURCE,
            content=b"hello",
        )


@pytest.mark.parametrize(
    "message_id",
    [
        b"",
        b"x" * 15,
        b"x" * 17,
        "invalid",
    ],
    ids=[
        "empty",
        "too_short",
        "too_long",
        "string",
    ],
)
def test_invalid_message_id(message_id):
    with pytest.raises(PayloadError):
        create_app_message(
            sender_node_id=SOURCE,
            recipient_node_id=DESTINATION,
            content=b"hello",
            message_id=message_id,
        )


@pytest.mark.parametrize(
    "timestamp",
    [-1, True, "123", 2**64],
    ids=[
        "negative",
        "boolean",
        "string",
        "overflow",
    ],
)
def test_invalid_timestamp(timestamp):
    with pytest.raises(PayloadError):
        create_app_message(
            sender_node_id=SOURCE,
            recipient_node_id=DESTINATION,
            content=b"hello",
            timestamp_ms=timestamp,
        )


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"\x13",
        b"\xff\x00",
        b"\x01\x00",
        b"\x13\x00",
        b"x" * 50001,
        "invalid",
        None,
    ],
    ids=[
        "empty",
        "too_short",
        "unknown_type",
        "unsupported_type",
        "invalid_payload",
        "oversized",
        "string",
        "none",
    ],
)
def test_invalid_encoded_message(data):
    with pytest.raises(PayloadError):
        decode_app_message(data)


def test_unsupported_message_type(message):
    with pytest.raises(PayloadError):
        encode_app_message(
            MessageType.PING,
            message,
        )


def test_message_type_is_checked(message):
    encoded = encode_app_message(
        MessageType.APP_MESSAGE,
        message,
    )

    modified = (
        bytes([MessageType.APP_ACK.value])
        + encoded[1:]
    )

    with pytest.raises(PayloadError):
        decode_app_message(modified)


def test_extra_field_rejected(message):
    message["unexpected"] = True

    with pytest.raises(PayloadError):
        encode_app_message(
            MessageType.APP_MESSAGE,
            message,
        )


def test_missing_field_rejected(message):
    del message["content"]

    with pytest.raises(PayloadError):
        encode_app_message(
            MessageType.APP_MESSAGE,
            message,
        )


def test_ack_cannot_contain_content(message):
    ack = create_app_ack(message)
    ack["content"] = b"unexpected"

    with pytest.raises(PayloadError):
        encode_app_message(
            MessageType.APP_ACK,
            ack,
        )