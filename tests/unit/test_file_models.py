"""Tests for file transfer state models."""

import hashlib

import pytest

from p2p.file_transfer.messages import (
    FileProtocolError,
)

from p2p.file_transfer.models import (
    FileMetadata,
    FileTransferError,
    FileTransferState,
    IncomingFileTransfer,
)


@pytest.fixture
def metadata():

    data = b"x" * 2500

    return FileMetadata(
        transfer_id=b"\x01" * 16,
        filename="test.bin",
        file_size=len(data),
        sha256=hashlib.sha256(data).digest(),
        chunk_size=1024,
        chunk_count=3,
    )


@pytest.fixture
def transfer(metadata, tmp_path):

    return IncomingFileTransfer(
        sender_node_id=b"\x02" * 32,
        metadata=metadata,
        partial_path=tmp_path / "test.part",
    )


def test_metadata_roundtrip(metadata):

    restored = FileMetadata.from_payload(
        metadata.to_payload()
    )

    assert restored == metadata


@pytest.mark.parametrize(
    "index, expected",
    [
        (0, 1024),
        (1, 1024),
        (2, 452),
    ],
)
def test_expected_chunk_size(
    metadata,
    index,
    expected,
):

    assert (
        metadata.expected_chunk_size(index)
        == expected
    )


@pytest.mark.parametrize(
    "index",
    [-1, 3, 100, True, None, "0"],
)
def test_invalid_chunk_index(metadata, index):

    with pytest.raises(FileProtocolError):

        metadata.expected_chunk_size(index)


def test_invalid_direct_metadata():

    with pytest.raises(FileProtocolError):

        FileMetadata(
            transfer_id=b"x",
            filename="../file.txt",
            file_size=0,
            sha256=b"x" * 32,
            chunk_size=1024,
            chunk_count=0,
        )


def test_initial_state(transfer):

    assert (
        transfer.state
        == FileTransferState.RECEIVING
    )

    assert transfer.received_bytes == 0

    assert transfer.progress == 0.0

    assert not transfer.terminal


def test_transfer_key(transfer):

    assert transfer.key == (
        b"\x02" * 32,
        b"\x01" * 16,
    )


def test_register_chunk(transfer):

    assert transfer.register_chunk(
        0,
        1024,
    )

    assert transfer.received_bytes == 1024

    assert transfer.received_chunks == {0}


def test_duplicate_registration(transfer):

    transfer.register_chunk(0, 1024)

    assert not transfer.register_chunk(
        0,
        1024,
    )

    assert transfer.received_bytes == 1024

    assert transfer.duplicate_chunks == 1


@pytest.mark.parametrize(
    "size",
    [0, -1, 100, 1025, True],
)
def test_invalid_chunk_size(transfer, size):

    with pytest.raises(FileTransferError):

        transfer.register_chunk(0, size)


def test_out_of_order_chunks(transfer):

    transfer.register_chunk(2, 452)

    transfer.register_chunk(0, 1024)

    transfer.register_chunk(1, 1024)

    assert transfer.all_chunks_received

    assert transfer.received_bytes == 2500

    assert transfer.progress == 100.0


def test_incomplete_cannot_verify(transfer):

    with pytest.raises(FileTransferError):

        transfer.transition(
            FileTransferState.VERIFYING
        )


def test_successful_lifecycle(
    transfer,
    tmp_path,
):

    transfer.register_chunk(0, 1024)

    transfer.register_chunk(1, 1024)

    transfer.register_chunk(2, 452)

    transfer.transition(
        FileTransferState.VERIFYING
    )

    transfer.final_path = (
        tmp_path / "test.bin"
    )

    transfer.transition(
        FileTransferState.COMPLETED
    )

    assert transfer.terminal


def test_complete_requires_final_path(
    transfer,
):

    transfer.register_chunk(0, 1024)

    transfer.register_chunk(1, 1024)

    transfer.register_chunk(2, 452)

    transfer.transition(
        FileTransferState.VERIFYING
    )

    with pytest.raises(FileTransferError):

        transfer.transition(
            FileTransferState.COMPLETED
        )


@pytest.mark.parametrize(
    "state",
    [
        FileTransferState.FAILED,
        FileTransferState.ABORTED,
        FileTransferState.EXPIRED,
    ],
)
def test_terminal_state(transfer, state):

    transfer.transition(state)

    assert transfer.terminal

    with pytest.raises(FileTransferError):

        transfer.transition(
            FileTransferState.RECEIVING
        )


def test_inactivity_timeout(transfer):

    transfer.last_activity = 100.0

    assert not transfer.is_expired(
        300,
        now=399.0,
    )

    assert transfer.is_expired(
        300,
        now=400.0,
    )


def test_activity_refresh(transfer):

    transfer.touch(now=200.0)

    assert transfer.last_activity == 200.0


def test_terminal_does_not_expire(transfer):

    transfer.transition(
        FileTransferState.ABORTED
    )

    assert not transfer.is_expired(
        300,
        now=10 ** 12,
    )


def test_empty_file(tmp_path):

    metadata = FileMetadata(
        transfer_id=b"\x01" * 16,
        filename="empty.txt",
        file_size=0,
        sha256=hashlib.sha256(b"").digest(),
        chunk_size=1024,
        chunk_count=0,
    )

    transfer = IncomingFileTransfer(
        sender_node_id=b"\x02" * 32,
        metadata=metadata,
        partial_path=tmp_path / "empty.part",
    )

    assert transfer.all_chunks_received

    assert transfer.progress == 100.0


@pytest.mark.parametrize(
    "sender",
    [
        b"",
        b"x" * 31,
        b"x" * 33,
        "x" * 32,
        None,
    ],
)
def test_invalid_sender(
    metadata,
    tmp_path,
    sender,
):

    with pytest.raises(FileTransferError):

        IncomingFileTransfer(
            sender_node_id=sender,
            metadata=metadata,
            partial_path=tmp_path / "test.part",
        )


def test_diagnostic_representation(transfer):

    transfer.register_chunk(0, 1024)

    data = transfer.to_dict()

    assert data["state"] == "RECEIVING"

    assert data["received_chunks"] == 1

    assert data["received_bytes"] == 1024

    assert data["progress"] == 40.96

    assert data["final_path"] is None