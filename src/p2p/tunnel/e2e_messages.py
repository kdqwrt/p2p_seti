
from __future__ import annotations

from enum import IntEnum

import msgpack

from p2p.tunnel.e2e import (
    E2EError,
    E2E_VERSION,
    MAX_E2E_PLAINTEXT,
    check_bytes,
)

from p2p.tunnel.messages import MAX_CIPHERTEXT_SIZE


class E2EMessageType(IntEnum):

    HELLO = 0x01
    RESPONSE = 0x02
    FINISH = 0x03
    READY = 0x04
    DATA = 0x05


E2E_FIELDS = {

    E2EMessageType.HELLO: (
        "tunnel_id",
        "source_node_id",
        "destination_node_id",
        "source_ephemeral",
        "source_nonce",
        "signature",
    ),

    E2EMessageType.RESPONSE: (
        "tunnel_id",
        "source_node_id",
        "destination_node_id",
        "destination_ephemeral",
        "destination_nonce",
        "transcript",
        "signature",
    ),

    E2EMessageType.FINISH: (
        "tunnel_id",
        "transcript",
        "confirmation",
    ),

    E2EMessageType.READY: (
        "tunnel_id",
        "transcript",
        "confirmation",
    ),

    E2EMessageType.DATA: (
        "tunnel_id",
        "packet",
    ),
}


FIELD_SIZES = {
    "tunnel_id": 16,
    "source_node_id": 32,
    "destination_node_id": 32,
    "source_ephemeral": 32,
    "destination_ephemeral": 32,
    "source_nonce": 32,
    "destination_nonce": 32,
    "transcript": 32,
    "signature": 64,
    "confirmation": 32,
}


def validate_e2e_message(
    message_type: E2EMessageType,
    payload: dict,
) -> None:

    if not isinstance(
        message_type,
        E2EMessageType,
    ):
        raise E2EError(
            "Unsupported E2E message type"
        )

    if not isinstance(payload, dict):
        raise E2EError(
            "E2E payload must be a map"
        )

    expected_fields = E2E_FIELDS[message_type]

    if set(payload) != set(expected_fields):
        raise E2EError(
            "Invalid E2E message fields"
        )

    for field in expected_fields:

        if field in FIELD_SIZES:

            check_bytes(
                payload[field],
                FIELD_SIZES[field],
                field,
            )

    if message_type in (
        E2EMessageType.HELLO,
        E2EMessageType.RESPONSE,
    ):

        if (
            payload["source_node_id"]
            == payload["destination_node_id"]
        ):
            raise E2EError(
                "Identical E2E endpoints"
            )

    if message_type == E2EMessageType.DATA:

        packet = payload["packet"]

        if not isinstance(packet, bytes):
            raise E2EError(
                "E2E packet must be bytes"
            )

        if not (
            25 <= len(packet)
            <= MAX_E2E_PLAINTEXT + 24
        ):
            raise E2EError(
                "Invalid E2E packet size"
            )


def encode_e2e_message(
    message_type: E2EMessageType,
    payload: dict,
) -> bytes:

    validate_e2e_message(
        message_type,
        payload,
    )

    fields = E2E_FIELDS[message_type]

    wire_message = [
        E2E_VERSION,
        int(message_type),
        *[payload[field] for field in fields],
    ]

    try:

        encoded = msgpack.packb(
            wire_message,
            use_bin_type=True,
        )

    except (TypeError, ValueError) as exc:

        raise E2EError(
            "E2E message encoding failed"
        ) from exc

    if len(encoded) > MAX_CIPHERTEXT_SIZE:
        raise E2EError(
            "E2E message exceeds tunnel limit"
        )

    return encoded


def decode_e2e_message(
    data: bytes,
) -> tuple[E2EMessageType, dict]:

    if not isinstance(data, bytes):
        raise E2EError(
            "Encoded E2E message must be bytes"
        )

    if not 1 <= len(data) <= MAX_CIPHERTEXT_SIZE:
        raise E2EError(
            "Invalid encoded E2E message size"
        )

    try:

        raw = msgpack.unpackb(
            data,
            raw=False,
            strict_map_key=True,
            max_array_len=16,
            max_map_len=0,
            max_str_len=0,
            max_bin_len=MAX_CIPHERTEXT_SIZE,
            max_ext_len=0,
        )

    except (
        msgpack.UnpackException,
        ValueError,
        TypeError,
    ) as exc:

        raise E2EError(
            "E2E message decoding failed"
        ) from exc

    if not isinstance(raw, list):
        raise E2EError(
            "E2E message must be an array"
        )

    if len(raw) < 2:
        raise E2EError(
            "Incomplete E2E message"
        )

    version = raw[0]
    raw_type = raw[1]

    if (
        type(version) is not int
        or version != E2E_VERSION
    ):
        raise E2EError(
            "Unsupported E2E version"
        )

    if type(raw_type) is not int:
        raise E2EError(
            "Invalid E2E message type"
        )

    try:

        message_type = E2EMessageType(
            raw_type
        )

    except ValueError as exc:

        raise E2EError(
            "Unknown E2E message type"
        ) from exc

    fields = E2E_FIELDS[message_type]

    if len(raw) != len(fields) + 2:
        raise E2EError(
            "Invalid E2E message length"
        )

    payload = dict(
        zip(fields, raw[2:])
    )

    validate_e2e_message(
        message_type,
        payload,
    )

    return message_type, payload
