"""Tests for safe incoming file storage."""

import hashlib
import os

from dataclasses import replace

import pytest

from p2p.file_transfer.messages import (
    FileProtocolError,
    calculate_chunk_count,
)

from p2p.file_transfer.models import (
    FileMetadata,
    FileTransferError,
    FileTransferState,
)

from p2p.file_transfer.storage import (
    FileTransferStorage,
    sha256_file,
)


SENDER_A = b"\x01" * 32

SENDER_B = b"\x02" * 32

TRANSFER_ID = b"\x03" * 16

CHUNK_SIZE = 1024


def make_metadata(
    data: bytes,
    *,
    transfer_id: bytes = TRANSFER_ID,
    filename: str = "test.bin",
) -> FileMetadata:

    return FileMetadata(
        transfer_id=transfer_id,
        filename=filename,
        file_size=len(data),
        sha256=hashlib.sha256(data).digest(),
        chunk_size=CHUNK_SIZE,
        chunk_count=calculate_chunk_count(
            len(data),
            CHUNK_SIZE,
        ),
    )


def send_chunks(
    storage,
    data: bytes,
    *,
    sender: bytes = SENDER_A,
    transfer_id: bytes = TRANSFER_ID,
):

    for index, offset in enumerate(
        range(
            0,
            len(data),
            CHUNK_SIZE,
        )
    ):

        storage.write_chunk(
            sender,
            transfer_id,
            index,
            data[
                offset:offset + CHUNK_SIZE
            ],
        )


@pytest.fixture
def storage(tmp_path):

    instance = FileTransferStorage(
        tmp_path / "node",
        max_file_size=1024 * 1024,
        max_active_transfers=2,
        timeout_seconds=30,
    )

    yield instance

    instance.close()


def test_storage_directories(storage):

    assert storage.root.is_dir()

    assert storage.partial_dir.is_dir()


def test_begin_transfer(storage):

    metadata = make_metadata(b"hello")

    transfer = storage.begin(
        SENDER_A,
        metadata,
    )

    assert transfer.partial_path.is_file()

    assert storage.active_count == 1


def test_metadata_retry(storage):

    metadata = make_metadata(b"hello")

    first = storage.begin(
        SENDER_A,
        metadata,
    )

    second = storage.begin(
        SENDER_A,
        metadata,
    )

    assert first is second

    assert storage.active_count == 1


def test_conflicting_metadata(storage):

    metadata = make_metadata(b"hello")

    storage.begin(
        SENDER_A,
        metadata,
    )

    conflicting = replace(
        metadata,
        filename="another.bin",
    )

    with pytest.raises(FileTransferError):

        storage.begin(
            SENDER_A,
            conflicting,
        )


def test_unknown_transfer(storage):

    with pytest.raises(FileTransferError):

        storage.write_chunk(
            SENDER_A,
            TRANSFER_ID,
            0,
            b"hello",
        )


def test_independent_senders(storage):

    metadata = make_metadata(b"hello")

    first = storage.begin(
        SENDER_A,
        metadata,
    )

    second = storage.begin(
        SENDER_B,
        metadata,
    )

    assert first.key != second.key

    assert (
        first.partial_path
        != second.partial_path
    )

    assert storage.active_count == 2


def test_sender_cannot_write_other_transfer(
    storage,
):

    metadata = make_metadata(b"hello")

    storage.begin(
        SENDER_A,
        metadata,
    )

    with pytest.raises(FileTransferError):

        storage.write_chunk(
            SENDER_B,
            TRANSFER_ID,
            0,
            b"hello",
        )


def test_sender_cannot_abort_other_transfer(
    storage,
):

    storage.begin(
        SENDER_A,
        make_metadata(b"hello"),
    )

    with pytest.raises(FileTransferError):

        storage.abort(
            SENDER_B,
            TRANSFER_ID,
        )


def test_active_transfer_limit(storage):

    storage.begin(
        SENDER_A,
        make_metadata(b"one"),
    )

    storage.begin(
        SENDER_B,
        make_metadata(b"two"),
    )

    with pytest.raises(FileTransferError):

        storage.begin(
            SENDER_A,

            make_metadata(
                b"three",
                transfer_id=b"\x04" * 16,
            ),
        )


def test_file_size_limit(tmp_path):

    storage = FileTransferStorage(
        tmp_path,
        max_file_size=10,
    )

    with pytest.raises(FileProtocolError):

        storage.begin(
            SENDER_A,
            make_metadata(b"x" * 11),
        )


@pytest.mark.parametrize(
    "size",
    [
        0,
        1,
        1023,
        1024,
        1025,
        4096,
        5000,
        100000,
    ],
)
def test_complete_file(storage, size):

    data = os.urandom(size)

    metadata = make_metadata(data)

    transfer = storage.begin(
        SENDER_A,
        metadata,
    )

    send_chunks(storage, data)

    path = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    assert path.is_file()

    assert path.read_bytes() == data

    assert sha256_file(path) == metadata.sha256

    assert not transfer.partial_path.exists()

    assert (
        transfer.state
        == FileTransferState.COMPLETED
    )

    assert storage.active_count == 0


def test_out_of_order_delivery(storage):

    data = os.urandom(2500)

    storage.begin(
        SENDER_A,
        make_metadata(data),
    )

    storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        2,
        data[2048:],
    )

    storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        0,
        data[:1024],
    )

    storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        1,
        data[1024:2048],
    )

    path = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    assert path.read_bytes() == data


def test_duplicate_chunk(storage):

    data = b"x" * 1024

    transfer = storage.begin(
        SENDER_A,
        make_metadata(data),
    )

    assert storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        0,
        data,
    )

    assert not storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        0,
        data,
    )

    assert transfer.received_bytes == 1024

    assert transfer.received_chunks == {0}

    assert transfer.duplicate_chunks == 1

    assert transfer.partial_path.stat().st_size == 1024


def test_conflicting_duplicate(storage):

    data = b"x" * 1024

    transfer = storage.begin(
        SENDER_A,
        make_metadata(data),
    )

    storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        0,
        data,
    )

    with pytest.raises(
        FileTransferError,
        match="Conflicting duplicate",
    ):

        storage.write_chunk(
            SENDER_A,
            TRANSFER_ID,
            0,
            b"y" * 1024,
        )

    assert (
        transfer.partial_path.read_bytes()
        == data
    )


def test_incomplete_file_rejected(storage):

    data = b"x" * 3000

    transfer = storage.begin(
        SENDER_A,
        make_metadata(data),
    )

    storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        0,
        data[:1024],
    )

    with pytest.raises(
        FileTransferError,
        match="Missing file chunks",
    ):

        storage.complete(
            SENDER_A,
            TRANSFER_ID,
        )

    assert (
        transfer.state
        == FileTransferState.RECEIVING
    )


def test_hash_mismatch(storage):

    metadata = make_metadata(b"hello")

    transfer = storage.begin(
        SENDER_A,
        metadata,
    )

    storage.write_chunk(
        SENDER_A,
        TRANSFER_ID,
        0,
        b"world",
    )

    with pytest.raises(
        FileTransferError,
        match="SHA-256 mismatch",
    ):

        storage.complete(
            SENDER_A,
            TRANSFER_ID,
        )

    assert (
        transfer.state
        == FileTransferState.FAILED
    )

    assert not transfer.partial_path.exists()

    assert storage.list_received_files() == []


def test_wrong_final_chunk_size(storage):

    storage.begin(
        SENDER_A,
        make_metadata(b"hello"),
    )

    with pytest.raises(FileTransferError):

        storage.write_chunk(
            SENDER_A,
            TRANSFER_ID,
            0,
            b"hell",
        )


def test_out_of_range_chunk(storage):

    storage.begin(
        SENDER_A,
        make_metadata(b"hello"),
    )

    with pytest.raises(FileProtocolError):

        storage.write_chunk(
            SENDER_A,
            TRANSFER_ID,
            1,
            b"hello",
        )


def test_complete_retry(storage):

    data = b"hello"

    storage.begin(
        SENDER_A,
        make_metadata(data),
    )

    send_chunks(storage, data)

    first = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    second = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    assert first == second

    assert len(
        storage.list_received_files()
    ) == 1


def test_same_filename_no_overwrite(storage):

    first_data = b"first"

    second_data = b"second"

    second_id = b"\x05" * 16

    storage.begin(
        SENDER_A,
        make_metadata(first_data),
    )

    send_chunks(
        storage,
        first_data,
    )

    first_path = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    storage.begin(
        SENDER_A,

        make_metadata(
            second_data,
            transfer_id=second_id,
        ),
    )

    send_chunks(
        storage,
        second_data,
        transfer_id=second_id,
    )

    second_path = storage.complete(
        SENDER_A,
        second_id,
    )

    assert first_path != second_path

    assert first_path.name == second_path.name

    assert first_path.read_bytes() == first_data

    assert second_path.read_bytes() == second_data


def test_abort_transfer(storage):

    transfer = storage.begin(
        SENDER_A,
        make_metadata(b"hello"),
    )

    assert storage.abort(
        SENDER_A,
        TRANSFER_ID,
    )

    assert (
        transfer.state
        == FileTransferState.ABORTED
    )

    assert not transfer.partial_path.exists()

    assert storage.active_count == 0


def test_expired_transfer_cleanup(storage):

    transfer = storage.begin(
        SENDER_A,
        make_metadata(b"hello"),
    )

    transfer.last_activity = 100.0

    assert storage.cleanup_expired(
        now=129.0,
    ) == 0

    assert storage.cleanup_expired(
        now=130.0,
    ) == 1

    assert (
        transfer.state
        == FileTransferState.EXPIRED
    )

    assert not transfer.partial_path.exists()

    assert storage.active_count == 0


def test_expired_transfer_releases_capacity(
    storage,
):

    first = storage.begin(
        SENDER_A,
        make_metadata(b"one"),
    )

    storage.begin(
        SENDER_B,
        make_metadata(b"two"),
    )

    storage.cleanup_expired(
        now=first.last_activity + 60,
    )

    new_transfer = storage.begin(
        SENDER_A,

        make_metadata(
            b"three",
            transfer_id=b"\x06" * 16,
        ),
    )

    assert (
        new_transfer.state
        == FileTransferState.RECEIVING
    )


def test_completed_file_survives_cleanup(
    storage,
):

    data = b"hello"

    storage.begin(
        SENDER_A,
        make_metadata(data),
    )

    send_chunks(storage, data)

    path = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    storage.cleanup_expired(
        now=10 ** 12,
    )

    assert path.read_bytes() == data


def test_close_removes_partial_files(storage):

    transfer = storage.begin(
        SENDER_A,
        make_metadata(b"hello"),
    )

    storage.close()

    assert not transfer.partial_path.exists()

    assert (
        transfer.state
        == FileTransferState.ABORTED
    )


def test_restart_removes_orphaned_partial(
    tmp_path,
):

    state = tmp_path / "node"

    first = FileTransferStorage(state)

    transfer = first.begin(
        SENDER_A,
        make_metadata(b"hello"),
    )

    path = transfer.partial_path

    assert path.exists()

    # Simulate abandoned state left by a dead
    # process. Do not reuse the first instance.
    FileTransferStorage(state)

    assert not path.exists()


def test_restart_preserves_completed_file(
    tmp_path,
):

    state = tmp_path / "node"

    first = FileTransferStorage(state)

    data = b"hello"

    first.begin(
        SENDER_A,
        make_metadata(data),
    )

    send_chunks(first, data)

    path = first.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    first.close()

    second = FileTransferStorage(state)

    assert path.read_bytes() == data

    assert len(
        second.list_received_files()
    ) == 1


def test_restart_cannot_overwrite_transfer(
    tmp_path,
):

    state = tmp_path / "node"

    first = FileTransferStorage(state)

    data = b"hello"

    metadata = make_metadata(data)

    first.begin(
        SENDER_A,
        metadata,
    )

    send_chunks(first, data)

    path = first.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    first.close()

    second = FileTransferStorage(state)

    with pytest.raises(FileTransferError):

        second.begin(
            SENDER_A,
            metadata,
        )

    assert path.read_bytes() == data


def test_unicode_filename(storage):

    data = b"report contents"

    storage.begin(
        SENDER_A,

        make_metadata(
            data,
            filename="Отчёт 2026.txt",
        ),
    )

    send_chunks(storage, data)

    path = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    assert path.name == "Отчёт 2026.txt"

    assert path.read_bytes() == data


def test_path_traversal_rejected():

    with pytest.raises(FileProtocolError):

        make_metadata(
            b"hello",
            filename="../outside.txt",
        )


def test_symlink_destination_rejected(
    storage,
    tmp_path,
):

    outside = tmp_path / "outside"

    outside.mkdir()

    sender_directory = (
        storage.root / SENDER_A.hex()
    )

    try:

        sender_directory.symlink_to(
            outside,
            target_is_directory=True,
        )

    except OSError:

        pytest.skip(
            "Symlink creation unavailable"
        )

    with pytest.raises(FileTransferError):

        storage.begin(
            SENDER_A,
            make_metadata(b"hello"),
        )

    assert list(outside.iterdir()) == []


def test_completed_file_not_removed_by_abort(
    storage,
):

    data = b"hello"

    storage.begin(
        SENDER_A,
        make_metadata(data),
    )

    send_chunks(storage, data)

    path = storage.complete(
        SENDER_A,
        TRANSFER_ID,
    )

    assert not storage.abort(
        SENDER_A,
        TRANSFER_ID,
    )

    assert path.read_bytes() == data