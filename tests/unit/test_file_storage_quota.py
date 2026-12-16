"""Sprint 7: file storage resource limits."""

import hashlib
import shutil

import pytest

from p2p.file_transfer.models import (
    FileMetadata,
    FileTransferError,
)

from p2p.file_transfer.messages import (
    calculate_chunk_count,
)

from p2p.file_transfer.storage import (
    FileTransferStorage,
)


SENDER = b"\x01" * 32

CHUNK_SIZE = 1024


def make_metadata(data, number=1):

    return FileMetadata(
        transfer_id=number.to_bytes(16, "big"),
        filename=f"file_{number}.bin",
        file_size=len(data),
        sha256=hashlib.sha256(data).digest(),
        chunk_size=CHUNK_SIZE,
        chunk_count=calculate_chunk_count(
            len(data),
            CHUNK_SIZE,
        ),
    )


@pytest.fixture
def storage(tmp_path):

    instance = FileTransferStorage(
        tmp_path / "node",
        max_file_size=4096,
        max_active_transfers=8,
        timeout_seconds=30,
    )

    instance.max_storage_bytes = 4096

    yield instance

    instance.close()


def complete_file(storage, data, number=1):

    metadata = make_metadata(data, number)

    storage.begin(
        SENDER,
        metadata,
    )

    for index, offset in enumerate(
        range(0, len(data), CHUNK_SIZE)
    ):

        storage.write_chunk(
            SENDER,
            metadata.transfer_id,
            index,
            data[offset:offset + CHUNK_SIZE],
        )

    return storage.complete(
        SENDER,
        metadata.transfer_id,
    )


def test_default_quota(tmp_path):

    instance = FileTransferStorage(
        tmp_path / "default",
        max_file_size=10000,
        max_active_transfers=3,
    )

    try:
        assert instance.max_storage_bytes == 30000

    finally:
        instance.close()


def test_empty_storage_usage(storage):

    usage = storage.storage_usage()

    assert usage["completed_bytes"] == 0

    assert usage["reserved_bytes"] == 0

    assert usage["total_bytes"] == 0

    assert usage["available_quota_bytes"] == 4096


def test_reserve_full_file_size(storage):

    storage.begin(
        SENDER,
        make_metadata(b"x" * 3000),
    )

    usage = storage.storage_usage()

    assert usage["reserved_bytes"] == 3000

    assert usage["pending_bytes"] == 3000

    assert usage["available_quota_bytes"] == 1096


def test_quota_exceeded(storage):

    storage.begin(
        SENDER,
        make_metadata(b"x" * 3000, 1),
    )

    with pytest.raises(
        FileTransferError,
        match="quota exceeded",
    ):

        storage.begin(
            SENDER,
            make_metadata(b"x" * 2000, 2),
        )

    assert storage.active_count == 1


def test_exact_quota_boundary(storage):

    storage.begin(
        SENDER,
        make_metadata(b"x" * 4096),
    )

    usage = storage.storage_usage()

    assert usage["total_bytes"] == 4096

    assert usage["available_quota_bytes"] == 0


def test_metadata_retry_does_not_reserve_twice(
    storage,
):

    metadata = make_metadata(b"x" * 3000)

    first = storage.begin(SENDER, metadata)

    second = storage.begin(SENDER, metadata)

    assert first is second

    assert (
        storage.storage_usage()["reserved_bytes"]
        == 3000
    )


def test_abort_releases_reservation(storage):

    metadata = make_metadata(b"x" * 4096)

    storage.begin(
        SENDER,
        metadata,
    )

    storage.abort(
        SENDER,
        metadata.transfer_id,
    )

    usage = storage.storage_usage()

    assert usage["reserved_bytes"] == 0

    assert usage["available_quota_bytes"] == 4096


def test_timeout_releases_reservation(storage):

    transfer = storage.begin(
        SENDER,
        make_metadata(b"x" * 4096),
    )

    storage.cleanup_expired(
        now=transfer.last_activity + 31
    )

    assert (
        storage.storage_usage()["reserved_bytes"]
        == 0
    )


def test_chunk_reduces_pending_bytes(storage):

    metadata = make_metadata(b"x" * 2048)

    storage.begin(
        SENDER,
        metadata,
    )

    storage.write_chunk(
        SENDER,
        metadata.transfer_id,
        0,
        b"x" * 1024,
    )

    usage = storage.storage_usage()

    assert usage["reserved_bytes"] == 2048

    assert usage["pending_bytes"] == 1024


def test_completion_converts_reservation(storage):

    complete_file(
        storage,
        b"x" * 3000,
    )

    usage = storage.storage_usage()

    assert usage["completed_bytes"] == 3000

    assert usage["reserved_bytes"] == 0

    assert usage["total_bytes"] == 3000


def test_completed_files_consume_quota(storage):

    complete_file(
        storage,
        b"x" * 3000,
        1,
    )

    with pytest.raises(
        FileTransferError,
        match="quota exceeded",
    ):

        storage.begin(
            SENDER,
            make_metadata(b"x" * 2000, 2),
        )


def test_restart_counts_completed_files(
    storage,
):

    complete_file(
        storage,
        b"x" * 3000,
    )

    state = storage.state_dir

    storage.close()

    restarted = FileTransferStorage(
        state,
        max_file_size=4096,
        max_active_transfers=1,
    )

    try:

        usage = restarted.storage_usage()

        assert usage["completed_bytes"] == 3000

        assert usage["available_quota_bytes"] == 1096

    finally:

        restarted.close()


def test_insufficient_disk_space(
    storage,
    monkeypatch,
):

    original = shutil.disk_usage(
        storage.root
    )

    low_space = original._replace(
        free=storage.min_free_disk_bytes
    )

    monkeypatch.setattr(
        shutil,
        "disk_usage",
        lambda path: low_space,
    )

    with pytest.raises(
        FileTransferError,
        match="Insufficient free disk space",
    ):

        storage.begin(
            SENDER,
            make_metadata(b"x" * 1024),
        )

    assert storage.active_count == 0


def test_disk_space_decreases_during_transfer(
    storage,
    monkeypatch,
):

    metadata = make_metadata(b"x" * 2048)

    transfer = storage.begin(
        SENDER,
        metadata,
    )

    original = shutil.disk_usage(
        storage.root
    )

    low_space = original._replace(
        free=storage.min_free_disk_bytes
    )

    monkeypatch.setattr(
        shutil,
        "disk_usage",
        lambda path: low_space,
    )

    with pytest.raises(
        FileTransferError,
        match="Insufficient free disk space",
    ):

        storage.write_chunk(
            SENDER,
            metadata.transfer_id,
            0,
            b"x" * 1024,
        )

    assert transfer.received_bytes == 0

    assert transfer.partial_path.stat().st_size == 0


def test_hash_failure_releases_reservation(
    storage,
):

    metadata = make_metadata(b"x" * 1024)

    storage.begin(
        SENDER,
        metadata,
    )

    storage.write_chunk(
        SENDER,
        metadata.transfer_id,
        0,
        b"y" * 1024,
    )

    with pytest.raises(FileTransferError):

        storage.complete(
            SENDER,
            metadata.transfer_id,
        )

    usage = storage.storage_usage()

    assert usage["reserved_bytes"] == 0

    assert usage["completed_bytes"] == 0