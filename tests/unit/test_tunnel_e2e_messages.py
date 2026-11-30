
import secrets

import msgpack
import pytest

from p2p.tunnel.e2e import (
    E2EError,
    E2E_VERSION,
    MAX_E2E_PLAINTEXT,
)

from p2p.tunnel.messages import (
    MAX_CIPHERTEXT_SIZE,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    E2E_FIELDS,
    FIELD_SIZES,
    validate_e2e_message,
    encode_e2e_message,
    decode_e2e_message,
)


def make_payload(message_type):

    payload = {}

    for field in E2E_FIELDS[message_type]:

        if field == "packet":

            payload[field] = secrets.token_bytes(64)

        else:

            payload[field] = secrets.token_bytes(
                FIELD_SIZES[field]
            )

    return payload


@pytest.mark.parametrize(
    "message_type",
    list(E2EMessageType),
)
def test_message_roundtrip(message_type):

    payload = make_payload(message_type)

    encoded = encode_e2e_message(
        message_type,
        payload,
    )

    decoded_type, decoded_payload = (
        decode_e2e_message(encoded)
    )

    assert decoded_type == message_type
    assert decoded_payload == payload


@pytest.mark.parametrize(
    "message_type",
    list(E2EMessageType),
)
def test_message_missing_field(message_type):

    payload = make_payload(message_type)

    payload.pop("tunnel_id")

    with pytest.raises(E2EError):

        encode_e2e_message(
            message_type,
            payload,
        )


@pytest.mark.parametrize(
    "message_type",
    list(E2EMessageType),
)
def test_message_extra_field(message_type):

    payload = make_payload(message_type)

    payload["unexpected"] = b"invalid"

    with pytest.raises(E2EError):

        encode_e2e_message(
            message_type,
            payload,
        )


@pytest.mark.parametrize(
    "message_type, field",
    [
        (message_type, field)
        for message_type, fields
        in E2E_FIELDS.items()
        for field in fields
        if field in FIELD_SIZES
    ],
)
def test_invalid_field_size(
    message_type,
    field,
):

    payload = make_payload(message_type)

    payload[field] = b"x"

    with pytest.raises(E2EError):

        encode_e2e_message(
            message_type,
            payload,
        )


@pytest.mark.parametrize(
    "message_type",
    list(E2EMessageType),
)
def test_invalid_tunnel_id_type(message_type):

    payload = make_payload(message_type)

    payload["tunnel_id"] = "a" * 16

    with pytest.raises(E2EError):

        encode_e2e_message(
            message_type,
            payload,
        )


@pytest.mark.parametrize(
    "message_type",
    [
        E2EMessageType.HELLO,
        E2EMessageType.RESPONSE,
    ],
)
def test_identical_endpoints_rejected(
    message_type,
):

    payload = make_payload(message_type)

    payload["destination_node_id"] = (
        payload["source_node_id"]
    )

    with pytest.raises(
        E2EError,
        match="Identical",
    ):

        encode_e2e_message(
            message_type,
            payload,
        )


@pytest.mark.parametrize(
    "version",
    [0, 2, 255, True, "1"],
)
def test_invalid_version(version):

    message_type = E2EMessageType.HELLO

    payload = make_payload(message_type)

    raw = [
        version,
        int(message_type),
        *[
            payload[field]
            for field in E2E_FIELDS[message_type]
        ],
    ]

    with pytest.raises(E2EError):

        decode_e2e_message(
            msgpack.packb(
                raw,
                use_bin_type=True,
            )
        )


@pytest.mark.parametrize(
    "raw_type",
    [0, 6, 255, True, "1", None],
)
def test_invalid_message_type(raw_type):

    raw = [
        E2E_VERSION,
        raw_type,
    ]

    with pytest.raises(E2EError):

        decode_e2e_message(
            msgpack.packb(
                raw,
                use_bin_type=True,
            )
        )


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"\xc1",
        b"\x95",
        None,
        "not bytes",
        b"x" * (MAX_CIPHERTEXT_SIZE + 1),
    ],
    ids=[
        "empty",
        "invalid-msgpack",
        "truncated",
        "none",
        "string",
        "oversized",
    ],
)
def test_invalid_encoded_message(data):

    with pytest.raises(E2EError):

        decode_e2e_message(data)


@pytest.mark.parametrize(
    "raw",
    [
        {},
        [],
        [E2E_VERSION],
        [E2E_VERSION, 1],
        [E2E_VERSION, 3, b"x"],
    ],
)
def test_invalid_message_structure(raw):

    with pytest.raises(E2EError):

        decode_e2e_message(
            msgpack.packb(
                raw,
                use_bin_type=True,
            )
        )


def test_trailing_bytes_rejected():

    message_type = E2EMessageType.HELLO

    encoded = encode_e2e_message(
        message_type,
        make_payload(message_type),
    )

    with pytest.raises(E2EError):

        decode_e2e_message(
            encoded + b"\x00"
        )


def test_maximum_data_packet():

    payload = {
        "tunnel_id": secrets.token_bytes(16),
        "packet": secrets.token_bytes(
            MAX_E2E_PLAINTEXT + 24
        ),
    }

    encoded = encode_e2e_message(
        E2EMessageType.DATA,
        payload,
    )

    assert len(encoded) <= MAX_CIPHERTEXT_SIZE

    message_type, decoded = decode_e2e_message(
        encoded
    )

    assert message_type == E2EMessageType.DATA
    assert decoded == payload


@pytest.mark.parametrize(
    "packet",
    [
        b"",
        b"x" * 24,
        b"x" * (MAX_E2E_PLAINTEXT + 25),
        "not bytes",
        None,
    ],
    ids=[
        "empty",
        "too-short",
        "oversized",
        "string",
        "none",
    ],
)
def test_invalid_data_packet(packet):

    payload = {
        "tunnel_id": secrets.token_bytes(16),
        "packet": packet,
    }

    with pytest.raises(E2EError):

        encode_e2e_message(
            E2EMessageType.DATA,
            payload,
        )


def test_deterministic_encoding():

    message_type = E2EMessageType.HELLO

    payload = make_payload(message_type)

    reversed_payload = dict(
        reversed(list(payload.items()))
    )

    assert (
        encode_e2e_message(
            message_type,
            payload,
        )
        ==
        encode_e2e_message(
            message_type,
            reversed_payload,
        )
    )


def test_plain_integer_type_rejected():

    with pytest.raises(E2EError):

        validate_e2e_message(
            1,
            make_payload(E2EMessageType.HELLO),
        )


def test_invalid_payload_type():

    with pytest.raises(E2EError):

        validate_e2e_message(
            E2EMessageType.HELLO,
            [],
        )


@pytest.mark.parametrize(
    "message_type",
    list(E2EMessageType),
)
def test_wire_message_extra_field(message_type):

    payload = make_payload(message_type)

    encoded = encode_e2e_message(
        message_type,
        payload,
    )

    raw = msgpack.unpackb(
        encoded,
        raw=False,
    )

    raw.append(b"unexpected")

    with pytest.raises(E2EError):

        decode_e2e_message(
            msgpack.packb(
                raw,
                use_bin_type=True,
            )
        )


@pytest.mark.parametrize(
    "message_type",
    list(E2EMessageType),
)
def test_wire_message_invalid_tunnel_id(
    message_type,
):

    payload = make_payload(message_type)

    encoded = encode_e2e_message(
        message_type,
        payload,
    )

    raw = msgpack.unpackb(
        encoded,
        raw=False,
    )

    raw[2] = b"invalid"

    with pytest.raises(E2EError):

        decode_e2e_message(
            msgpack.packb(
                raw,
                use_bin_type=True,
            )
        )
