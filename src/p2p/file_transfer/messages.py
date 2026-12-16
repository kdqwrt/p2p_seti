from __future__ import annotations

import re
import unicodedata

from enum import IntEnum

import msgpack

from p2p.file_transfer.constants import (
    FILE_PROTOCOL_VERSION,
    FILE_TRANSFER_ID_SIZE,
    FILE_HASH_SIZE,
    MIN_FILE_CHUNK_SIZE,
    MAX_FILE_CHUNK_SIZE,
    DEFAULT_MAX_FILE_SIZE,
    MAX_FILENAME_BYTES,
)

from p2p.tunnel.e2e import MAX_E2E_PLAINTEXT


class FileProtocolError(ValueError):
    """Invalid file transfer protocol message."""


class FileMessageType(IntEnum):
    FILE_META = 1
    FILE_META_ACK = 2
    FILE_CHUNK = 3
    FILE_CHUNK_ACK = 4
    FILE_COMPLETE = 5
    FILE_COMPLETE_ACK = 6
    FILE_ABORT = 7


# A separate namespace inside E2E plaintext.
FILE_MESSAGE_MAGIC = b"P2PF"


WINDOWS_RESERVED_NAMES = frozenset({
    "CON",
    "PRN",
    "AUX",
    "NUL",
    "CONIN$",
    "CONOUT$",
    "COM1",
    "COM2",
    "COM3",
    "COM4",
    "COM5",
    "COM6",
    "COM7",
    "COM8",
    "COM9",
    "LPT1",
    "LPT2",
    "LPT3",
    "LPT4",
    "LPT5",
    "LPT6",
    "LPT7",
    "LPT8",
    "LPT9",
})


UNSAFE_FILENAME_PATTERN = re.compile(
    r'[<>:"/\\|?*]'
)


MESSAGE_FIELDS = {
    FileMessageType.FILE_META: frozenset({
        "transfer_id",
        "filename",
        "file_size",
        "sha256",
        "chunk_size",
        "chunk_count",
    }),

    FileMessageType.FILE_META_ACK: frozenset({
        "transfer_id",
        "accepted",
        "reason",
    }),

    FileMessageType.FILE_CHUNK: frozenset({
        "transfer_id",
        "chunk_index",
        "data",
    }),

    FileMessageType.FILE_CHUNK_ACK: frozenset({
        "transfer_id",
        "chunk_index",
        "accepted",
        "reason",
    }),

    FileMessageType.FILE_COMPLETE: frozenset({
        "transfer_id",
    }),

    FileMessageType.FILE_COMPLETE_ACK: frozenset({
        "transfer_id",
        "accepted",
        "sha256",
        "reason",
    }),

    FileMessageType.FILE_ABORT: frozenset({
        "transfer_id",
        "reason",
    }),
}


def validate_filename(filename: str) -> str:
    """Reject unsafe or ambiguous filenames."""

    if type(filename) is not str:
        raise FileProtocolError(
            "Filename must be a string"
        )

    if not filename:
        raise FileProtocolError(
            "Filename must not be empty"
        )

    if filename != unicodedata.normalize("NFC", filename):
        raise FileProtocolError(
            "Filename must use NFC normalization"
        )

    if filename in {".", ".."}:
        raise FileProtocolError(
            "Invalid filename"
        )

    if filename != filename.strip():
        raise FileProtocolError(
            "Filename contains surrounding whitespace"
        )

    if filename.endswith("."):
        raise FileProtocolError(
            "Filename must not end with a dot"
        )

    if UNSAFE_FILENAME_PATTERN.search(filename):
        raise FileProtocolError(
            "Filename contains forbidden characters"
        )

    if any(
        unicodedata.category(char).startswith("C")
        for char in filename
    ):
        raise FileProtocolError(
            "Filename contains control characters"
        )

    normalized = unicodedata.normalize(
        "NFKC",
        filename,
    )

    if UNSAFE_FILENAME_PATTERN.search(normalized):
        raise FileProtocolError(
            "Filename contains unsafe Unicode characters"
        )

    if normalized in {".", ".."}:
        raise FileProtocolError(
            "Invalid normalized filename"
        )

    stem = normalized.split(".", 1)[0].rstrip().upper()

    if stem in WINDOWS_RESERVED_NAMES:
        raise FileProtocolError(
            "Reserved Windows filename"
        )

    if len(filename.encode("utf-8")) > MAX_FILENAME_BYTES:
        raise FileProtocolError(
            "Filename exceeds maximum size"
        )

    return filename


def validate_transfer_id(value: bytes) -> None:

    if type(value) is not bytes:
        raise FileProtocolError(
            "Transfer ID must be bytes"
        )

    if len(value) != FILE_TRANSFER_ID_SIZE:
        raise FileProtocolError(
            "Invalid transfer ID size"
        )


def validate_hash(value: bytes) -> None:

    if type(value) is not bytes:
        raise FileProtocolError(
            "SHA-256 must be bytes"
        )

    if len(value) != FILE_HASH_SIZE:
        raise FileProtocolError(
            "Invalid SHA-256 size"
        )


def validate_integer(
    name: str,
    value: int,
    minimum: int,
    maximum: int,
) -> None:

    if type(value) is not int:
        raise FileProtocolError(
            f"{name} must be an integer"
        )

    if not minimum <= value <= maximum:
        raise FileProtocolError(
            f"{name} is outside allowed range"
        )


def validate_accepted(value: bool) -> None:

    if type(value) is not bool:
        raise FileProtocolError(
            "accepted must be a boolean"
        )


def validate_reason(value: str) -> None:

    if type(value) is not str:
        raise FileProtocolError(
            "Reason must be a string"
        )

    if len(value.encode("utf-8")) > 256:
        raise FileProtocolError(
            "Reason exceeds maximum size"
        )

    if any(
        unicodedata.category(char).startswith("C")
        for char in value
    ):
        raise FileProtocolError(
            "Reason contains control characters"
        )


def calculate_chunk_count(
    file_size: int,
    chunk_size: int,
) -> int:

    validate_integer(
        "file_size",
        file_size,
        0,
        2 ** 63 - 1,
    )

    validate_integer(
        "chunk_size",
        chunk_size,
        MIN_FILE_CHUNK_SIZE,
        MAX_FILE_CHUNK_SIZE,
    )

    if file_size == 0:
        return 0

    return (
        file_size + chunk_size - 1
    ) // chunk_size


def validate_file_payload(
    message_type: FileMessageType,
    payload: dict,
    *,
    max_file_size: int = DEFAULT_MAX_FILE_SIZE,
    max_chunk_size: int = MAX_FILE_CHUNK_SIZE,
) -> None:

    if not isinstance(
        message_type,
        FileMessageType,
    ):
        raise FileProtocolError(
            "Unknown file message type"
        )

    if type(payload) is not dict:
        raise FileProtocolError(
            "Payload must be a dictionary"
        )

    expected_fields = MESSAGE_FIELDS[message_type]

    if set(payload) != expected_fields:
        raise FileProtocolError(
            "Invalid file message fields"
        )

    validate_transfer_id(
        payload["transfer_id"]
    )

    if message_type == FileMessageType.FILE_META:

        validate_filename(
            payload["filename"]
        )

        validate_hash(
            payload["sha256"]
        )

        validate_integer(
            "file_size",
            payload["file_size"],
            0,
            max_file_size,
        )

        validate_integer(
            "chunk_size",
            payload["chunk_size"],
            MIN_FILE_CHUNK_SIZE,
            max_chunk_size,
        )

        validate_integer(
            "chunk_count",
            payload["chunk_count"],
            0,
            2 ** 63 - 1,
        )

        expected_count = calculate_chunk_count(
            payload["file_size"],
            payload["chunk_size"],
        )

        if payload["chunk_count"] != expected_count:
            raise FileProtocolError(
                "Invalid chunk count"
            )

    elif message_type == FileMessageType.FILE_CHUNK:

        validate_integer(
            "chunk_index",
            payload["chunk_index"],
            0,
            2 ** 63 - 1,
        )

        data = payload["data"]

        if type(data) is not bytes:
            raise FileProtocolError(
                "Chunk data must be bytes"
            )

        if not 1 <= len(data) <= max_chunk_size:
            raise FileProtocolError(
                "Invalid chunk data size"
            )

    elif message_type == FileMessageType.FILE_META_ACK:

        validate_accepted(
            payload["accepted"]
        )

        validate_reason(
            payload["reason"]
        )

    elif message_type == FileMessageType.FILE_CHUNK_ACK:

        validate_integer(
            "chunk_index",
            payload["chunk_index"],
            0,
            2 ** 63 - 1,
        )

        validate_accepted(
            payload["accepted"]
        )

        validate_reason(
            payload["reason"]
        )

    elif message_type == FileMessageType.FILE_COMPLETE:

        # Transfer ID is the only required field.
        pass

    elif message_type == FileMessageType.FILE_COMPLETE_ACK:

        validate_accepted(
            payload["accepted"]
        )

        validate_reason(
            payload["reason"]
        )

        if payload["accepted"]:

            validate_hash(
                payload["sha256"]
            )

        elif payload["sha256"] is not None:

            validate_hash(
                payload["sha256"]
            )

    elif message_type == FileMessageType.FILE_ABORT:

        validate_reason(
            payload["reason"]
        )

        if not payload["reason"]:
            raise FileProtocolError(
                "Abort reason must not be empty"
            )


def _strict_object_pairs(pairs):

    result = {}

    for key, value in pairs:

        if type(key) is not str:
            raise FileProtocolError(
                "Payload keys must be strings"
            )

        if key in result:
            raise FileProtocolError(
                "Duplicate payload field"
            )

        result[key] = value

    return result


def encode_file_message(
    message_type: FileMessageType,
    payload: dict,
    *,
    max_file_size: int = DEFAULT_MAX_FILE_SIZE,
    max_chunk_size: int = MAX_FILE_CHUNK_SIZE,
) -> bytes:

    validate_file_payload(
        message_type,
        payload,
        max_file_size=max_file_size,
        max_chunk_size=max_chunk_size,
    )

    encoded = msgpack.packb(
        payload,
        use_bin_type=True,
    )

    result = (
        FILE_MESSAGE_MAGIC
        + bytes([
            FILE_PROTOCOL_VERSION,
            message_type.value,
        ])
        + encoded
    )

    if len(result) > MAX_E2E_PLAINTEXT:
        raise FileProtocolError(
            "File message exceeds E2E limit"
        )

    return result


def is_file_message(data: bytes) -> bool:

    return (
        type(data) is bytes
        and data.startswith(FILE_MESSAGE_MAGIC)
    )


def decode_file_message(
    data: bytes,
    *,
    max_file_size: int = DEFAULT_MAX_FILE_SIZE,
    max_chunk_size: int = MAX_FILE_CHUNK_SIZE,
) -> tuple[FileMessageType, dict]:

    if type(data) is not bytes:
        raise FileProtocolError(
            "File message must be bytes"
        )

    if not 7 <= len(data) <= MAX_E2E_PLAINTEXT:
        raise FileProtocolError(
            "Invalid file message size"
        )

    if not data.startswith(FILE_MESSAGE_MAGIC):
        raise FileProtocolError(
            "Invalid file protocol marker"
        )

    if data[4] != FILE_PROTOCOL_VERSION:
        raise FileProtocolError(
            "Unsupported file protocol version"
        )

    try:
        message_type = FileMessageType(data[5])

    except ValueError as exc:
        raise FileProtocolError(
            "Unknown file message type"
        ) from exc

    try:
        payload = msgpack.unpackb(
            data[6:],
            raw=False,
            strict_map_key=True,
            object_pairs_hook=_strict_object_pairs,
            max_str_len=MAX_E2E_PLAINTEXT,
            max_bin_len=MAX_E2E_PLAINTEXT,
            max_array_len=16,
            max_map_len=16,
            max_ext_len=0,
        )

    except (
        ValueError,
        TypeError,
        msgpack.UnpackException,
    ) as exc:

        raise FileProtocolError(
            "Invalid MessagePack payload"
        ) from exc

    validate_file_payload(
        message_type,
        payload,
        max_file_size=max_file_size,
        max_chunk_size=max_chunk_size,
    )

    return message_type, payload