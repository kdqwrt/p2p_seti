import pytest

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    calculate_node_id,
)

from p2p.protocol.constants import (
    MAX_FRAME_PAYLOAD,
    MessageType,
)

from p2p.protocol.contact import Contact

from p2p.protocol.payload_codec import (
    PayloadError,
    encode_payload,
)

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
    MAX_CIPHERTEXT_SIZE,
    MAX_APP_MESSAGE_SIZE,
    encode_tunnel_message,
    decode_tunnel_message,
)


def node_id(number):
    return number.to_bytes(32, "big")


TUNNEL_ID = b"T" * 16
PACKET_ID = b"P" * 16
MESSAGE_ID = b"M" * 16

SIGNATURE = b"S" * 64
CREATED_AT_MS = 1796000000000


@pytest.fixture
def contacts():
    result = []

    for index in range(5):
        private_key = Ed25519PrivateKey.generate()

        public_key = private_key.public_key().public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )

        result.append(
            Contact(
                node_id=calculate_node_id(public_key),
                identity_algorithm=IDENTITY_ALGORITHM,
                identity_public_key=public_key,
                host="127.0.0.1",
                port=9101 + index,
            )
        )

    return result


@pytest.fixture
def payloads(contacts):
    return {
        MessageType.TUNNEL_BUILD: {
            "tunnel_id": TUNNEL_ID,
            "route": contacts,
            "ttl_seconds": 300,
            "hop_index": 1,
            "created_at_ms": CREATED_AT_MS,
            "source_signature": SIGNATURE,
        },

        MessageType.TUNNEL_BUILD_OK: {
            "tunnel_id": TUNNEL_ID,
            "confirmations": [
                {
                    "node_id": contact.node_id,
                    "hop_index": index,
                    "signature": SIGNATURE,
                }
                for index, contact in enumerate(
                    contacts[1:],
                    start=1,
                )
            ],
        },

        MessageType.TUNNEL_BUILD_FAIL: {
            "tunnel_id": TUNNEL_ID,
            "failed_node_id": contacts[2].node_id,
            "code": "RELAY_UNAVAILABLE",
            "reason": "Connection timeout",
        },

        MessageType.TUNNEL_DATA: {
            "tunnel_id": TUNNEL_ID,
            "packet_id": PACKET_ID,
            "direction": FORWARD,
            "hop_index": 1,
            "ciphertext": b"encrypted-data",
        },

        MessageType.TUNNEL_ACK: {
            "tunnel_id": TUNNEL_ID,
            "packet_id": PACKET_ID,
            "accepted": True,
        },

        MessageType.TUNNEL_CLOSE: {
            "tunnel_id": TUNNEL_ID,
            "hop_index": 1,
            "reason": "ttl_expired",
        },

        MessageType.APP_MESSAGE: {
            "message_id": MESSAGE_ID,
            "sender_node_id": contacts[0].node_id,
            "recipient_node_id": contacts[-1].node_id,
            "timestamp_ms": 1000,
            "content": "Привет!".encode("utf-8"),
        },

        MessageType.APP_ACK: {
            "message_id": MESSAGE_ID,
            "sender_node_id": contacts[-1].node_id,
            "recipient_node_id": contacts[0].node_id,
            "timestamp_ms": 1001,
        },
    }


MESSAGE_TYPES = [
    MessageType.TUNNEL_BUILD,
    MessageType.TUNNEL_BUILD_OK,
    MessageType.TUNNEL_BUILD_FAIL,
    MessageType.TUNNEL_DATA,
    MessageType.TUNNEL_ACK,
    MessageType.TUNNEL_CLOSE,
    MessageType.APP_MESSAGE,
    MessageType.APP_ACK,
]


@pytest.mark.parametrize("message_type", MESSAGE_TYPES)
def test_message_roundtrip(payloads, message_type):
    original = payloads[message_type]

    encoded = encode_tunnel_message(
        message_type,
        original,
    )

    decoded = decode_tunnel_message(
        message_type,
        encoded,
    )

    assert decoded == original


@pytest.mark.parametrize("message_type", MESSAGE_TYPES)
def test_reject_missing_field(payloads, message_type):
    payload = dict(payloads[message_type])
    payload.pop(next(iter(payload)))

    with pytest.raises(PayloadError):
        encode_tunnel_message(message_type, payload)


@pytest.mark.parametrize("message_type", MESSAGE_TYPES)
def test_reject_extra_field(payloads, message_type):
    payload = dict(payloads[message_type])
    payload["unexpected"] = True

    with pytest.raises(PayloadError):
        encode_tunnel_message(message_type, payload)


@pytest.mark.parametrize(
    "message_type",
    MESSAGE_TYPES[:6],
)
def test_reject_invalid_tunnel_id(payloads, message_type):
    payload = dict(payloads[message_type])
    payload["tunnel_id"] = b"invalid"

    with pytest.raises(PayloadError, match="tunnel_id"):
        encode_tunnel_message(message_type, payload)


@pytest.mark.parametrize(
    "message_type",
    MESSAGE_TYPES[6:],
)
def test_reject_invalid_message_id(payloads, message_type):
    payload = dict(payloads[message_type])
    payload["message_id"] = b"invalid"

    with pytest.raises(PayloadError, match="message_id"):
        encode_tunnel_message(message_type, payload)


@pytest.mark.parametrize(
    "message_type",
    [
        MessageType.TUNNEL_DATA,
        MessageType.TUNNEL_ACK,
    ],
)
def test_reject_invalid_packet_id(payloads, message_type):
    payload = dict(payloads[message_type])
    payload["packet_id"] = b"invalid"

    with pytest.raises(PayloadError, match="packet_id"):
        encode_tunnel_message(message_type, payload)


def test_reject_short_route(payloads, contacts):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])
    payload["route"] = contacts[:4]

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


def test_reject_duplicate_route_node(payloads, contacts):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])

    payload["route"] = [
        contacts[0],
        contacts[1],
        contacts[1],
        contacts[3],
        contacts[4],
    ]

    with pytest.raises(PayloadError, match="duplicate"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


@pytest.mark.parametrize(
    "ttl",
    [0, -1, True, 1.5, 0x100000000],
)
def test_reject_invalid_ttl(payloads, ttl):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])
    payload["ttl_seconds"] = ttl

    with pytest.raises(PayloadError, match="ttl_seconds"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


@pytest.mark.parametrize(
    "hop_index",
    [0, -1, 5, True, 256],
)
def test_reject_invalid_build_hop(payloads, hop_index):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])
    payload["hop_index"] = hop_index

    with pytest.raises(PayloadError, match="hop_index"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


def test_accept_destination_build_hop(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])
    payload["hop_index"] = 4

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_BUILD,
        payload,
    )

    decoded = decode_tunnel_message(
        MessageType.TUNNEL_BUILD,
        encoded,
    )

    assert decoded["hop_index"] == 4


def test_reject_duplicate_confirmations(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    confirmations = payload["confirmations"]
    payload["confirmations"] = [
        confirmations[0],
        confirmations[0],
    ]

    with pytest.raises(PayloadError, match="Duplicate"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_reject_empty_confirmations(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])
    payload["confirmations"] = []

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_reject_invalid_confirmation_id(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    confirmation = dict(payload["confirmations"][0])
    confirmation["node_id"] = b"invalid"
    payload["confirmations"] = [confirmation]

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


@pytest.mark.parametrize(
    "direction",
    [FORWARD, BACKWARD],
)
def test_valid_direction(payloads, direction):
    payload = dict(payloads[MessageType.TUNNEL_DATA])
    payload["direction"] = direction

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_DATA,
        payload,
    )

    decoded = decode_tunnel_message(
        MessageType.TUNNEL_DATA,
        encoded,
    )

    assert decoded["direction"] == direction


@pytest.mark.parametrize(
    "direction",
    ["unknown", None, 1, True],
)
def test_reject_invalid_direction(payloads, direction):
    payload = dict(payloads[MessageType.TUNNEL_DATA])
    payload["direction"] = direction

    with pytest.raises(PayloadError, match="direction"):
        encode_tunnel_message(
            MessageType.TUNNEL_DATA,
            payload,
        )


@pytest.mark.parametrize(
    "ciphertext",
    [
        b"",
        "plaintext",
        b"x" * (MAX_CIPHERTEXT_SIZE + 1),
    ],
    ids=["empty", "wrong_type", "oversized"],
)
def test_reject_invalid_ciphertext(payloads, ciphertext):
    payload = dict(payloads[MessageType.TUNNEL_DATA])
    payload["ciphertext"] = ciphertext

    with pytest.raises(PayloadError, match="ciphertext"):
        encode_tunnel_message(
            MessageType.TUNNEL_DATA,
            payload,
        )


def test_maximum_ciphertext_size(payloads):
    payload = dict(payloads[MessageType.TUNNEL_DATA])
    payload["ciphertext"] = b"x" * MAX_CIPHERTEXT_SIZE

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_DATA,
        payload,
    )

    assert len(encoded) <= MAX_FRAME_PAYLOAD

    decoded = decode_tunnel_message(
        MessageType.TUNNEL_DATA,
        encoded,
    )

    assert decoded == payload


@pytest.mark.parametrize(
    "accepted",
    [0, 1, "true", None],
)
def test_reject_invalid_ack_flag(payloads, accepted):
    payload = dict(payloads[MessageType.TUNNEL_ACK])
    payload["accepted"] = accepted

    with pytest.raises(PayloadError, match="boolean"):
        encode_tunnel_message(
            MessageType.TUNNEL_ACK,
            payload,
        )


@pytest.mark.parametrize(
    "content",
    [
        b"",
        "not-bytes",
        b"x" * (MAX_APP_MESSAGE_SIZE + 1),
    ],
    ids=["empty", "wrong_type", "oversized"],
)
def test_reject_invalid_app_content(payloads, content):
    payload = dict(payloads[MessageType.APP_MESSAGE])
    payload["content"] = content

    with pytest.raises(PayloadError, match="content"):
        encode_tunnel_message(
            MessageType.APP_MESSAGE,
            payload,
        )


@pytest.mark.parametrize(
    "timestamp",
    [-1, True, 1.5, 0x10000000000000000],
)
def test_reject_invalid_timestamp(payloads, timestamp):
    payload = dict(payloads[MessageType.APP_MESSAGE])
    payload["timestamp_ms"] = timestamp

    with pytest.raises(PayloadError, match="timestamp_ms"):
        encode_tunnel_message(
            MessageType.APP_MESSAGE,
            payload,
        )


def test_reject_same_app_participants(payloads):
    payload = dict(payloads[MessageType.APP_MESSAGE])

    payload["recipient_node_id"] = payload["sender_node_id"]

    with pytest.raises(PayloadError, match="different"):
        encode_tunnel_message(
            MessageType.APP_MESSAGE,
            payload,
        )


def test_reject_empty_close_reason(payloads):
    payload = dict(payloads[MessageType.TUNNEL_CLOSE])
    payload["reason"] = ""

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_CLOSE,
            payload,
        )


def test_reject_unsupported_message_type():
    with pytest.raises(PayloadError):
        encode_tunnel_message(MessageType.PING, {})


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"\xc1",
        b"\x81",
        b"\x90",
        b"x" * (MAX_FRAME_PAYLOAD + 1),
    ],
    ids=[
        "empty",
        "invalid_msgpack",
        "truncated_map",
        "wrong_container",
        "oversized",
    ],
)
def test_reject_invalid_encoded_payload(data):
    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.TUNNEL_DATA,
            data,
        )


def test_decode_rejects_invalid_fields():
    encoded = encode_payload({
        "tunnel_id": TUNNEL_ID,
    })

    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.TUNNEL_DATA,
            encoded,
        )


def test_decode_rejects_invalid_route(payloads, contacts):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])

    payload["route"] = [
        contact.to_dict()
        for contact in contacts
    ]

    payload["route"][1]["node_id"] = b"\x00" * 32

    encoded = encode_payload(payload)

    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            encoded,
        )


def test_decode_rejects_wrong_ciphertext_type(payloads):
    payload = dict(payloads[MessageType.TUNNEL_DATA])
    payload["ciphertext"] = "plaintext"

    encoded = encode_payload(payload)

    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.TUNNEL_DATA,
            encoded,
        )


def test_decode_rejects_wrong_message_type(payloads):
    encoded = encode_tunnel_message(
        MessageType.APP_MESSAGE,
        payloads[MessageType.APP_MESSAGE],
    )

    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.APP_ACK,
            encoded,
        )


# ==================================================
# Дополнительные тесты подписанного построения
# ==================================================


@pytest.mark.parametrize(
    "created_at_ms",
    [
        0,
        -1,
        True,
        1.5,
        "1000",
        None,
        0x10000000000000000,
    ],
)
def test_reject_invalid_build_creation_time(
    payloads,
    created_at_ms,
):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])
    payload["created_at_ms"] = created_at_ms

    with pytest.raises(
        PayloadError,
        match="created_at_ms",
    ):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


@pytest.mark.parametrize(
    "signature",
    [
        b"",
        b"x" * 63,
        b"x" * 65,
        "invalid",
        None,
    ],
)
def test_reject_invalid_source_signature(
    payloads,
    signature,
):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])
    payload["source_signature"] = signature

    with pytest.raises(
        PayloadError,
        match="source_signature",
    ):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


@pytest.mark.parametrize(
    "field",
    [
        "created_at_ms",
        "source_signature",
    ],
)
def test_reject_missing_build_security_field(
    payloads,
    field,
):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])
    del payload[field]

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


@pytest.mark.parametrize(
    "signature",
    [
        b"",
        b"x" * 63,
        b"x" * 65,
        "invalid",
        None,
    ],
)
def test_reject_invalid_confirmation_signature(
    payloads,
    signature,
):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    confirmation = dict(payload["confirmations"][0])
    confirmation["signature"] = signature
    payload["confirmations"] = [confirmation]

    with pytest.raises(PayloadError, match="signature"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


@pytest.mark.parametrize(
    "hop_index",
    [0, -1, True, 256, "1"],
)
def test_reject_invalid_confirmation_hop(
    payloads,
    hop_index,
):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    confirmation = dict(payload["confirmations"][0])
    confirmation["hop_index"] = hop_index
    payload["confirmations"] = [confirmation]

    with pytest.raises(PayloadError, match="hop_index"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


@pytest.mark.parametrize(
    "field",
    [
        "node_id",
        "hop_index",
        "signature",
    ],
)
def test_reject_missing_confirmation_field(
    payloads,
    field,
):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    confirmation = dict(payload["confirmations"][0])
    del confirmation[field]

    payload["confirmations"] = [confirmation]

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_reject_extra_confirmation_field(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    confirmation = dict(payload["confirmations"][0])
    confirmation["extra"] = True

    payload["confirmations"] = [confirmation]

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_reject_duplicate_confirmation_index(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    first = dict(payload["confirmations"][0])
    second = dict(payload["confirmations"][1])

    second["hop_index"] = first["hop_index"]

    payload["confirmations"] = [first, second]

    with pytest.raises(PayloadError, match="Duplicate"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_reject_reversed_confirmations(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    payload["confirmations"] = list(
        reversed(payload["confirmations"])
    )

    with pytest.raises(PayloadError, match="order"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_reject_confirmation_gap(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    payload["confirmations"] = [
        payload["confirmations"][0],
        payload["confirmations"][2],
    ]

    with pytest.raises(PayloadError, match="order"):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_accept_partial_confirmation_chain(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    payload["confirmations"] = payload["confirmations"][2:]

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_BUILD_OK,
        payload,
    )

    decoded = decode_tunnel_message(
        MessageType.TUNNEL_BUILD_OK,
        encoded,
    )

    assert decoded == payload


def test_accept_destination_confirmation(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    payload["confirmations"] = [
        payload["confirmations"][-1]
    ]

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_BUILD_OK,
        payload,
    )

    decoded = decode_tunnel_message(
        MessageType.TUNNEL_BUILD_OK,
        encoded,
    )

    assert decoded == payload


def test_reject_legacy_build_format(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])

    del payload["created_at_ms"]
    del payload["source_signature"]

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            payload,
        )


def test_reject_legacy_build_ok_format(contacts):
    payload = {
        "tunnel_id": TUNNEL_ID,
        "confirmed_nodes": [
            contact.node_id
            for contact in contacts[1:]
        ],
    }

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            payload,
        )


def test_decode_rejects_invalid_source_signature(payloads):
    payload = dict(payloads[MessageType.TUNNEL_BUILD])

    payload["route"] = [
        contact.to_dict()
        for contact in payload["route"]
    ]

    payload["source_signature"] = b"invalid"

    encoded = encode_payload(payload)

    with pytest.raises(
        PayloadError,
        match="source_signature",
    ):
        decode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            encoded,
        )


def test_decode_rejects_invalid_confirmation_signature(
    payloads,
):
    payload = dict(payloads[MessageType.TUNNEL_BUILD_OK])

    confirmation = dict(payload["confirmations"][0])
    confirmation["signature"] = b"invalid"

    payload["confirmations"] = [confirmation]

    encoded = encode_payload(payload)

    with pytest.raises(PayloadError, match="signature"):
        decode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            encoded,
        )

# ==================================================
# Тесты согласованной активации туннеля
# ==================================================


@pytest.fixture
def commit_payload(payloads):
    return {
        "tunnel_id": TUNNEL_ID,
        "hop_index": 1,
        "confirmations": [
            dict(item)
            for item in payloads[
                MessageType.TUNNEL_BUILD_OK
            ]["confirmations"]
        ],
        "source_signature": SIGNATURE,
    }


@pytest.mark.parametrize("hop_index", [1, 2, 3, 4])
def test_commit_roundtrip(commit_payload, hop_index):
    commit_payload["hop_index"] = hop_index

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_COMMIT,
        commit_payload,
    )

    decoded = decode_tunnel_message(
        MessageType.TUNNEL_COMMIT,
        encoded,
    )

    assert decoded == commit_payload


def test_commit_ok_roundtrip():
    payload = {
        "tunnel_id": TUNNEL_ID,
    }

    encoded = encode_tunnel_message(
        MessageType.TUNNEL_COMMIT_OK,
        payload,
    )

    decoded = decode_tunnel_message(
        MessageType.TUNNEL_COMMIT_OK,
        encoded,
    )

    assert decoded == payload


@pytest.mark.parametrize(
    "hop_index",
    [0, -1, 5, 256, True, "1"],
)
def test_reject_invalid_commit_hop(
    commit_payload,
    hop_index,
):
    commit_payload["hop_index"] = hop_index

    with pytest.raises(PayloadError, match="hop_index"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


@pytest.mark.parametrize(
    "signature",
    [b"", b"x" * 63, b"x" * 65, "invalid", None],
)
def test_reject_invalid_commit_signature(
    commit_payload,
    signature,
):
    commit_payload["source_signature"] = signature

    with pytest.raises(
        PayloadError,
        match="source_signature",
    ):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


@pytest.mark.parametrize(
    "field",
    [
        "tunnel_id",
        "hop_index",
        "confirmations",
        "source_signature",
    ],
)
def test_reject_missing_commit_field(
    commit_payload,
    field,
):
    del commit_payload[field]

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_extra_commit_field(commit_payload):
    commit_payload["unexpected"] = True

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


@pytest.mark.parametrize("count", [0, 1, 2, 3])
def test_reject_incomplete_commit_chain(
    commit_payload,
    count,
):
    commit_payload["confirmations"] = (
        commit_payload["confirmations"][:count]
    )

    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_commit_chain_not_starting_at_one(
    commit_payload,
):
    for confirmation in commit_payload["confirmations"]:
        confirmation["hop_index"] += 1

    with pytest.raises(PayloadError, match="start"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_duplicate_commit_node(commit_payload):
    confirmations = commit_payload["confirmations"]

    confirmations[1]["node_id"] = (
        confirmations[0]["node_id"]
    )

    with pytest.raises(PayloadError, match="Duplicate"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_duplicate_commit_hop(commit_payload):
    confirmations = commit_payload["confirmations"]

    confirmations[1]["hop_index"] = (
        confirmations[0]["hop_index"]
    )

    with pytest.raises(PayloadError, match="Duplicate"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_reversed_commit_chain(commit_payload):
    commit_payload["confirmations"].reverse()

    with pytest.raises(PayloadError, match="order"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_commit_chain_gap(commit_payload):
    commit_payload["confirmations"][-1]["hop_index"] = 5

    with pytest.raises(PayloadError, match="order"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_invalid_commit_confirmation_signature(
    commit_payload,
):
    commit_payload["confirmations"][0]["signature"] = b"bad"

    with pytest.raises(PayloadError, match="signature"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


def test_reject_invalid_commit_tunnel_id(commit_payload):
    commit_payload["tunnel_id"] = b"invalid"

    with pytest.raises(PayloadError, match="tunnel_id"):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            commit_payload,
        )


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"tunnel_id": b"invalid"},
        {"tunnel_id": TUNNEL_ID, "extra": True},
    ],
)
def test_reject_invalid_commit_ok(payload):
    with pytest.raises(PayloadError):
        encode_tunnel_message(
            MessageType.TUNNEL_COMMIT_OK,
            payload,
        )


def test_decode_rejects_invalid_commit_signature(
    commit_payload,
):
    commit_payload["source_signature"] = b"invalid"

    encoded = encode_payload(commit_payload)

    with pytest.raises(PayloadError, match="source_signature"):
        decode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            encoded,
        )


def test_decode_rejects_incomplete_commit_chain(
    commit_payload,
):
    commit_payload["confirmations"].pop()

    encoded = encode_payload(commit_payload)

    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.TUNNEL_COMMIT,
            encoded,
        )


def test_decode_rejects_invalid_commit_ok():
    encoded = encode_payload({
        "tunnel_id": TUNNEL_ID,
        "unexpected": True,
    })

    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.TUNNEL_COMMIT_OK,
            encoded,
        )


def test_decode_rejects_commit_as_build_ok(
    commit_payload,
):
    encoded = encode_tunnel_message(
        MessageType.TUNNEL_COMMIT,
        commit_payload,
    )

    with pytest.raises(PayloadError):
        decode_tunnel_message(
            MessageType.TUNNEL_BUILD_OK,
            encoded,
        )