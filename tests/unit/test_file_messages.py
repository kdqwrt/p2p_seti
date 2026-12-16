
import hashlib

import msgpack
import pytest

from p2p.file_transfer.constants import (
    MAX_FILE_CHUNK_SIZE,
    DEFAULT_MAX_FILE_SIZE,
)

from p2p.file_transfer.messages import (
    FILE_MESSAGE_MAGIC,
    FileMessageType,
    FileProtocolError,
    calculate_chunk_count,
    validate_filename,
    encode_file_message,
    decode_file_message,
    is_file_message,
)

from p2p.tunnel.e2e import MAX_E2E_PLAINTEXT


TRANSFER_ID = b"\x01" * 16
FILE_HASH = hashlib.sha256(b"example").digest()


@pytest.fixture
def metadata():

    return {
        "transfer_id": TRANSFER_ID,
        "filename": "example.txt",
        "file_size": 7,
        "sha256": FILE_HASH,
        "chunk_size": MAX_FILE_CHUNK_SIZE,
        "chunk_count": 1,
    }


@pytest.mark.parametrize(
    "filename",
    [
        "test.txt",
        "document.pdf",
        "archive.zip",
        "photo.png",
        "my file.txt",
        "Документ.txt",
        "отчёт_2026.pdf",
        "file-01.bin",
    ],
)
def test_valid_filename(filename):

    assert validate_filename(filename) == filename


@pytest.mark.parametrize(
    "filename",
    [
        "",
        ".",
        "..",
        "../test.txt",
        "../../secret.txt",
        "..\\secret.txt",
        "/etc/passwd",
        "C:\\Windows\\file.txt",
        "\\\\server\\share",
        "folder/file.txt",
        "folder\\file.txt",
        "file.txt:stream",
        "NUL",
        "CON.txt",
        "AUX.pdf",
        "PRN.txt",
        "COM1.txt",
        "LPT9.txt",
        "COM¹.txt",
        "file.",
        "file.txt ",
        " file.txt",
        "file\x00.txt",
        "file\n.txt",
        "file\r.txt",
        "file\t.txt",
        "file?.txt",
        "file*.txt",
        "file<.txt",
        "file>.txt",
        'file".txt',
        "file|.txt",
        "a" * 201,
        "я" * 101,
        None,
        123,
        b"file.txt",
    ],
)
def test_invalid_filename(filename):

    with pytest.raises(FileProtocolError):
        validate_filename(filename)


@pytest.mark.parametrize(
    "size, expected",
    [
        (0, 0),
        (1, 1),
        (49151, 1),
        (49152, 1),
        (49153, 2),
        (98304, 2),
        (98305, 3),
    ],
)
def test_calculate_chunk_count(size, expected):

    assert calculate_chunk_count(
        size,
        49152,
    ) == expected


def test_metadata_roundtrip(metadata):

    encoded = encode_file_message(
        FileMessageType.FILE_META,
        metadata,
    )

    message_type, decoded = decode_file_message(
        encoded
    )

    assert message_type == FileMessageType.FILE_META
    assert decoded == metadata


def test_empty_file_metadata(metadata):

    metadata["file_size"] = 0

    metadata["chunk_count"] = 0

    metadata["sha256"] = hashlib.sha256(
        b""
    ).digest()

    encoded = encode_file_message(
        FileMessageType.FILE_META,
        metadata,
    )

    _, decoded = decode_file_message(encoded)

    assert decoded["file_size"] == 0
    assert decoded["chunk_count"] == 0


@pytest.mark.parametrize(
    "field, value",
    [
        ("transfer_id", b"x"),
        ("transfer_id", "not bytes"),
        ("transfer_id", b"x" * 17),
        ("filename", "../secret.txt"),
        ("file_size", -1),
        ("file_size", True),
        ("file_size", DEFAULT_MAX_FILE_SIZE + 1),
        ("sha256", b"x" * 31),
        ("sha256", b"x" * 33),
        ("chunk_size", 0),
        ("chunk_size", MAX_FILE_CHUNK_SIZE + 1),
        ("chunk_count", -1),
        ("chunk_count", 2),
        ("chunk_count", True),
    ],
)
def test_invalid_metadata(metadata, field, value):

    metadata[field] = value

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
        )


def test_metadata_missing_field(metadata):

    del metadata["sha256"]

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
        )


def test_metadata_unknown_field(metadata):

    metadata["unexpected"] = True

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
        )


def test_custom_file_size_limit(metadata):

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
            max_file_size=6,
        )


@pytest.mark.parametrize(
    "size",
    [
        1,
        1024,
        4096,
        16384,
        32768,
        MAX_FILE_CHUNK_SIZE,
    ],
)
def test_chunk_roundtrip(size):

    payload = {
        "transfer_id": TRANSFER_ID,
        "chunk_index": 0,
        "data": b"x" * size,
    }

    encoded = encode_file_message(
        FileMessageType.FILE_CHUNK,
        payload,
    )

    message_type, decoded = decode_file_message(
        encoded
    )

    assert message_type == FileMessageType.FILE_CHUNK
    assert decoded == payload


def test_max_chunk_fits_e2e():

    payload = {
        "transfer_id": TRANSFER_ID,
        "chunk_index": 2 ** 63 - 1,
        "data": b"x" * MAX_FILE_CHUNK_SIZE,
    }

    encoded = encode_file_message(
        FileMessageType.FILE_CHUNK,
        payload,
    )

    assert len(encoded) <= MAX_E2E_PLAINTEXT


@pytest.mark.parametrize(
    "value",
    [
        -1,
        True,
        False,
        None,
        "0",
        1.5,
        2 ** 63,
    ],
)
def test_invalid_chunk_index(value):

    payload = {
        "transfer_id": TRANSFER_ID,
        "chunk_index": value,
        "data": b"data",
    }

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_CHUNK,
            payload,
        )


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"x" * (MAX_FILE_CHUNK_SIZE + 1),
        "data",
        None,
        123,
    ],
    ids=[
        "empty",
        "oversized",
        "string",
        "none",
        "integer",
    ],
)
def test_invalid_chunk_data(data):

    payload = {
        "transfer_id": TRANSFER_ID,
        "chunk_index": 0,
        "data": data,
    }

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_CHUNK,
            payload,
        )


@pytest.mark.parametrize("accepted", [True, False])
def test_meta_ack_roundtrip(accepted):

    payload = {
        "transfer_id": TRANSFER_ID,
        "accepted": accepted,
        "reason": "" if accepted else "Rejected",
    }

    encoded = encode_file_message(
        FileMessageType.FILE_META_ACK,
        payload,
    )

    message_type, decoded = decode_file_message(
        encoded
    )

    assert message_type == FileMessageType.FILE_META_ACK
    assert decoded == payload


@pytest.mark.parametrize("accepted", [True, False])
def test_chunk_ack_roundtrip(accepted):

    payload = {
        "transfer_id": TRANSFER_ID,
        "chunk_index": 10,
        "accepted": accepted,
        "reason": "" if accepted else "Invalid chunk",
    }

    encoded = encode_file_message(
        FileMessageType.FILE_CHUNK_ACK,
        payload,
    )

    message_type, decoded = decode_file_message(
        encoded
    )

    assert message_type == FileMessageType.FILE_CHUNK_ACK
    assert decoded == payload


@pytest.mark.parametrize(
    "value",
    [0, 1, "true", None],
)
def test_invalid_ack_flag(value):

    payload = {
        "transfer_id": TRANSFER_ID,
        "accepted": value,
        "reason": "",
    }

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_META_ACK,
            payload,
        )


def test_complete_roundtrip():

    payload = {
        "transfer_id": TRANSFER_ID,
    }

    encoded = encode_file_message(
        FileMessageType.FILE_COMPLETE,
        payload,
    )

    message_type, decoded = decode_file_message(
        encoded
    )

    assert message_type == FileMessageType.FILE_COMPLETE
    assert decoded == payload


@pytest.mark.parametrize("accepted", [True, False])
def test_complete_ack_roundtrip(accepted):

    payload = {
        "transfer_id": TRANSFER_ID,
        "accepted": accepted,
        "sha256": FILE_HASH if accepted else None,
        "reason": "" if accepted else "Hash mismatch",
    }

    encoded = encode_file_message(
        FileMessageType.FILE_COMPLETE_ACK,
        payload,
    )

    message_type, decoded = decode_file_message(
        encoded
    )

    assert (
        message_type
        == FileMessageType.FILE_COMPLETE_ACK
    )

    assert decoded == payload


def test_successful_complete_ack_requires_hash():

    payload = {
        "transfer_id": TRANSFER_ID,
        "accepted": True,
        "sha256": None,
        "reason": "",
    }

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_COMPLETE_ACK,
            payload,
        )


def test_abort_roundtrip():

    payload = {
        "transfer_id": TRANSFER_ID,
        "reason": "Transfer cancelled",
    }

    encoded = encode_file_message(
        FileMessageType.FILE_ABORT,
        payload,
    )

    message_type, decoded = decode_file_message(
        encoded
    )

    assert message_type == FileMessageType.FILE_ABORT
    assert decoded == payload


@pytest.mark.parametrize(
    "reason",
    ["", "x" * 257, None, 123, "error\nmessage"],
)
def test_invalid_abort_reason(reason):

    payload = {
        "transfer_id": TRANSFER_ID,
        "reason": reason,
    }

    with pytest.raises(FileProtocolError):
        encode_file_message(
            FileMessageType.FILE_ABORT,
            payload,
        )


def test_invalid_protocol_version(metadata):

    encoded = bytearray(
        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
        )
    )

    encoded[4] = 255

    with pytest.raises(FileProtocolError):
        decode_file_message(bytes(encoded))


def test_unknown_message_type(metadata):

    encoded = bytearray(
        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
        )
    )

    encoded[5] = 255

    with pytest.raises(FileProtocolError):
        decode_file_message(bytes(encoded))


def test_invalid_magic(metadata):

    encoded = bytearray(
        encode_file_message(
            FileMessageType.FILE_META,
            metadata,
        )
    )

    encoded[0] = 0

    with pytest.raises(FileProtocolError):
        decode_file_message(bytes(encoded))


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"P2PF",
        b"P2PF\x01",
        b"P2PF\x01\x01",
        b"P2PF\x01\x01\xc1",
        b"x" * (MAX_E2E_PLAINTEXT + 1),
        None,
        "invalid",
    ],
    ids=[
        "empty",
        "magic_only",
        "missing_type",
        "missing_payload",
        "invalid_msgpack",
        "oversized",
        "none",
        "string",
    ],
)
def test_invalid_encoded_message(data):

    with pytest.raises(FileProtocolError):
        decode_file_message(data)


def test_truncated_message(metadata):

    encoded = encode_file_message(
        FileMessageType.FILE_META,
        metadata,
    )

    with pytest.raises(FileProtocolError):
        decode_file_message(encoded[:-1])


def test_trailing_bytes(metadata):

    encoded = encode_file_message(
        FileMessageType.FILE_META,
        metadata,
    )

    with pytest.raises(FileProtocolError):
        decode_file_message(encoded + b"\x00")


def test_duplicate_payload_fields():

    packer = msgpack.Packer(use_bin_type=True)

    payload = (
        packer.pack_map_header(2)
        + packer.pack("transfer_id")
        + packer.pack(TRANSFER_ID)
        + packer.pack("transfer_id")
        + packer.pack(TRANSFER_ID)
    )

    encoded = (
        FILE_MESSAGE_MAGIC
        + bytes([
            1,
            FileMessageType.FILE_COMPLETE.value,
        ])
        + payload
    )

    with pytest.raises(FileProtocolError):
        decode_file_message(encoded)


def test_file_message_detection(metadata):

    encoded = encode_file_message(
        FileMessageType.FILE_META,
        metadata,
    )

    assert is_file_message(encoded)

    assert not is_file_message(
        b"ordinary application message"
    )

    assert not is_file_message(b"")
    assert not is_file_message(None)