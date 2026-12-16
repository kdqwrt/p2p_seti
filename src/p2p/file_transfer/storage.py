from __future__ import annotations

import hashlib
import hmac
import os
import shutil
import stat
import threading
import time

from pathlib import Path

from p2p.file_transfer.constants import (
    DEFAULT_MAX_FILE_SIZE,
    DEFAULT_MAX_ACTIVE_TRANSFERS,
    DEFAULT_FILE_TIMEOUT_SECONDS,
    DEFAULT_FILE_CHUNK_SIZE,
    FILE_RECEIVE_DIRECTORY,
    FILE_PARTIAL_DIRECTORY,
    MIN_FILE_CHUNK_SIZE,
    MAX_FILE_CHUNK_SIZE,
)

from p2p.file_transfer.messages import (
    validate_transfer_id,
)

from p2p.file_transfer.models import (
    FileMetadata,
    FileTransferError,
    FileTransferState,
    IncomingFileTransfer,
)


HASH_READ_SIZE = 1024 * 1024

MAX_TERMINAL_RECORDS = 1024
MIN_FREE_DISK_BYTES = 64 * 1024 * 1024


def sha256_file(path: Path) -> bytes:
    """Calculate SHA-256 without loading the entire file."""

    digest = hashlib.sha256()

    with path.open("rb") as stream:

        while True:

            block = stream.read(HASH_READ_SIZE)

            if not block:

                break

            digest.update(block)

    return digest.digest()


def validate_sender_node_id(
    sender_node_id: bytes,
) -> None:

    if (
        type(sender_node_id) is not bytes
        or len(sender_node_id) != 32
    ):

        raise FileTransferError(
            "Sender NodeID must be 32 bytes"
        )


def ensure_not_link(path: Path) -> None:
    """Reject symlinks and Windows reparse points."""

    try:

        info = path.lstat()

    except FileNotFoundError:

        return

    if stat.S_ISLNK(info.st_mode):

        raise FileTransferError(
            "Symbolic links are not allowed"
        )

    attributes = getattr(
        info,
        "st_file_attributes",
        0,
    )

    reparse_flag = getattr(
        stat,
        "FILE_ATTRIBUTE_REPARSE_POINT",
        0x400,
    )

    if attributes & reparse_flag:

        raise FileTransferError(
            "Reparse points are not allowed"
        )


class FileTransferStorage:
    """Bounded local storage for authenticated senders."""

    def __init__(
        self,
        node_state_dir: str | Path,
        *,
        max_file_size: int = DEFAULT_MAX_FILE_SIZE,
        max_chunk_size: int = DEFAULT_FILE_CHUNK_SIZE,
        max_active_transfers: int = (
            DEFAULT_MAX_ACTIVE_TRANSFERS
        ),
        timeout_seconds: int = (
            DEFAULT_FILE_TIMEOUT_SECONDS
        ),
    ) -> None:

        limits = {
            "max_file_size": max_file_size,
            "max_chunk_size": max_chunk_size,
            "max_active_transfers": max_active_transfers,
            "timeout_seconds": timeout_seconds,
        }

        for name, value in limits.items():

            if type(value) is not int or value <= 0:

                raise FileTransferError(
                    f"Invalid storage limit: {name}"
                )

        if not (
            MIN_FILE_CHUNK_SIZE
            <= max_chunk_size
            <= MAX_FILE_CHUNK_SIZE
        ):

            raise FileTransferError(
                "Invalid chunk size limit"
            )

        if max_file_size > 2 ** 63 - 1:

            raise FileTransferError(
                "Invalid file size limit"
            )

        self.max_file_size = max_file_size

        self.max_chunk_size = max_chunk_size

        self.max_active_transfers = (
            max_active_transfers
        )

        self.timeout_seconds = timeout_seconds

        self.max_storage_bytes = (
            max_file_size * max_active_transfers
        )

        self.min_free_disk_bytes = MIN_FREE_DISK_BYTES

        self.state_dir = Path(
            node_state_dir
        ).resolve()

        self.state_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.root = (
            self.state_dir / FILE_RECEIVE_DIRECTORY
        )

        ensure_not_link(self.root)

        self.root.mkdir(
            exist_ok=True,
        )

        self.root = self.root.resolve()

        self.partial_dir = (
            self.root / FILE_PARTIAL_DIRECTORY
        )

        ensure_not_link(self.partial_dir)

        self.partial_dir.mkdir(
            exist_ok=True,
        )

        self._lock = threading.RLock()

        self._transfers: dict[
            tuple[bytes, bytes],
            IncomingFileTransfer,
        ] = {}

        # Incomplete transfers cannot resume
        # after process restart in this version.
        self._cleanup_orphaned_partials()

    def _checked_path(
        self,
        path: Path,
    ) -> Path:

        absolute = path.absolute()

        if not absolute.is_relative_to(
            self.root
        ):

            raise FileTransferError(
                "Path is outside receive directory"
            )

        ensure_not_link(self.root)

        current = self.root

        relative = absolute.relative_to(
            self.root
        )

        for part in relative.parts:

            if part == "..":

                raise FileTransferError(
                    "Path traversal is not allowed"
                )

            current = current / part

            ensure_not_link(current)

        resolved = absolute.resolve()

        if not resolved.is_relative_to(
            self.root
        ):

            raise FileTransferError(
                "Resolved path is outside receive directory"
            )

        return resolved

    def _cleanup_orphaned_partials(
        self,
    ) -> None:

        self._checked_path(self.partial_dir)

        for path in self.partial_dir.glob("*.part"):

            stem = path.stem

            sender, separator, transfer = (
                stem.partition("_")
            )

            if (
                separator != "_"
                or len(sender) != 64
                or len(transfer) != 32
            ):

                continue

            try:

                bytes.fromhex(sender)

                bytes.fromhex(transfer)

            except ValueError:

                continue

            checked = self._checked_path(path)

            if checked.is_file():

                checked.unlink()

    @staticmethod
    def _key(
        sender_node_id: bytes,
        transfer_id: bytes,
    ) -> tuple[bytes, bytes]:

        validate_sender_node_id(
            sender_node_id
        )

        validate_transfer_id(
            transfer_id
        )

        return sender_node_id, transfer_id

    def _partial_path(
        self,
        sender_node_id: bytes,
        transfer_id: bytes,
    ) -> Path:

        filename = (
            sender_node_id.hex()
            + "_"
            + transfer_id.hex()
            + ".part"
        )

        return self._checked_path(
            self.partial_dir / filename
        )

    def _transfer_directory(
        self,
        sender_node_id: bytes,
        transfer_id: bytes,
    ) -> Path:

        return self._checked_path(
            self.root
            / sender_node_id.hex()
            / transfer_id.hex()
        )

    def _require(
        self,
        sender_node_id: bytes,
        transfer_id: bytes,
    ) -> IncomingFileTransfer:

        key = self._key(
            sender_node_id,
            transfer_id,
        )

        transfer = self._transfers.get(key)

        if transfer is None:

            raise FileTransferError(
                "Unknown file transfer"
            )

        return transfer

    def _prune_terminal_records(
        self,
    ) -> None:

        terminal = [
            (key, transfer)

            for key, transfer
            in self._transfers.items()

            if transfer.terminal
        ]

        terminal.sort(
            key=lambda item: (
                item[1].last_activity
            )
        )

        excess = (
            len(terminal)
            - MAX_TERMINAL_RECORDS
        )

        if excess > 0:

            for key, _ in terminal[:excess]:

                del self._transfers[key]

    @property
    def active_count(self) -> int:

        with self._lock:

            return sum(
                not transfer.terminal

                for transfer
                in self._transfers.values()
            )
    def storage_usage(self) -> dict:
        """Return committed and reserved storage usage."""

        with self._lock:

            completed_bytes = sum(
                item["file_size"]
                for item in self.list_received_files()
            )

            active_transfers = [
                transfer
                for transfer in self._transfers.values()
                if not transfer.terminal
            ]

            reserved_bytes = sum(
                transfer.metadata.file_size
                for transfer in active_transfers
            )

            # Count bytes that may still need disk allocation.
            pending_bytes = sum(
                max(
                    0,
                    transfer.metadata.file_size
                    - transfer.received_bytes,
                )
                for transfer in active_transfers
            )

            total_bytes = (
                completed_bytes + reserved_bytes
            )

            free_disk_bytes = shutil.disk_usage(
                self.root
            ).free

            return {
                "completed_bytes": completed_bytes,
                "reserved_bytes": reserved_bytes,
                "pending_bytes": pending_bytes,
                "total_bytes": total_bytes,
                "max_storage_bytes": self.max_storage_bytes,
                "available_quota_bytes": max(
                    0,
                    self.max_storage_bytes - total_bytes,
                ),
                "free_disk_bytes": free_disk_bytes,
                "min_free_disk_bytes": self.min_free_disk_bytes,
                "active_transfers": len(active_transfers),
            }

    def _check_storage_capacity(
        self,
        file_size: int,
    ) -> None:
        """Reject transfers exceeding storage capacity."""

        usage = self.storage_usage()

        if (
            usage["total_bytes"] + file_size
            > self.max_storage_bytes
        ):
            raise FileTransferError(
                "File storage quota exceeded"
            )

        required_free_bytes = (
            usage["pending_bytes"]
            + file_size
            + self.min_free_disk_bytes
        )

        if usage["free_disk_bytes"] < required_free_bytes:
            raise FileTransferError(
                "Insufficient free disk space"
            )

    def _check_chunk_capacity(
        self,
        chunk_size: int,
    ) -> None:
        """Check disk space before writing a new chunk."""

        free_bytes = shutil.disk_usage(
            self.root
        ).free

        if (
            free_bytes
            < chunk_size + self.min_free_disk_bytes
        ):
            raise FileTransferError(
                "Insufficient free disk space for chunk"
            )

    def begin(
        self,
        sender_node_id: bytes,
        metadata: FileMetadata,
    ) -> IncomingFileTransfer:

        if not isinstance(
            metadata,
            FileMetadata,
        ):

            raise FileTransferError(
                "Invalid file metadata"
            )

        key = self._key(
            sender_node_id,
            metadata.transfer_id,
        )

        metadata.validate(
            max_file_size=self.max_file_size,
            max_chunk_size=self.max_chunk_size,
        )

        with self._lock:

            self.cleanup_expired()

            existing = self._transfers.get(key)

            if existing is not None:

                if existing.metadata != metadata:

                    raise FileTransferError(
                        "Conflicting transfer metadata"
                    )

                if existing.state in {
                    FileTransferState.RECEIVING,
                    FileTransferState.COMPLETED,
                }:

                    existing.touch()

                    return existing

                raise FileTransferError(
                    "Transfer already terminated"
                )

            if (
                self.active_count
                >= self.max_active_transfers
            ):

                raise FileTransferError(
                    "Too many active file transfers"
                )
            self._check_storage_capacity(
                metadata.file_size
            )

            final_directory = (
                self._transfer_directory(
                    sender_node_id,
                    metadata.transfer_id,
                )
            )

            if final_directory.exists():

                raise FileTransferError(
                    "Transfer destination already exists"
                )

            partial_path = self._partial_path(
                sender_node_id,
                metadata.transfer_id,
            )

            # Exclusive creation prevents accidental
            # replacement of an existing partial file.
            with partial_path.open("xb"):

                pass

            transfer = IncomingFileTransfer(
                sender_node_id=sender_node_id,
                metadata=metadata,
                partial_path=partial_path,
            )

            self._transfers[key] = transfer

            return transfer

    def get(
        self,
        sender_node_id: bytes,
        transfer_id: bytes,
    ) -> IncomingFileTransfer | None:

        key = self._key(
            sender_node_id,
            transfer_id,
        )

        with self._lock:

            return self._transfers.get(key)

    def write_chunk(
        self,
        sender_node_id: bytes,
        transfer_id: bytes,
        chunk_index: int,
        data: bytes,
    ) -> bool:
        """
        Return True for a new chunk.

        Return False for an identical duplicate.
        Reject conflicting duplicates.
        """

        if type(data) is not bytes:

            raise FileTransferError(
                "Chunk data must be bytes"
            )

        with self._lock:

            self.cleanup_expired()

            transfer = self._require(
                sender_node_id,
                transfer_id,
            )

            if (
                transfer.state
                != FileTransferState.RECEIVING
            ):

                raise FileTransferError(
                    "Transfer is not receiving chunks"
                )

            expected_size = (
                transfer.metadata.expected_chunk_size(
                    chunk_index
                )
            )

            if len(data) != expected_size:

                raise FileTransferError(
                    "Unexpected chunk size"
                )

            offset = (
                chunk_index
                * transfer.metadata.chunk_size
            )

            path = self._checked_path(
                transfer.partial_path
            )

            try:

                with path.open("r+b") as stream:

                    stream.seek(offset)

                    if (
                        chunk_index
                        in transfer.received_chunks
                    ):

                        existing = stream.read(
                            expected_size
                        )

                        if not hmac.compare_digest(
                            existing,
                            data,
                        ):

                            raise FileTransferError(
                                "Conflicting duplicate chunk"
                            )

                        return transfer.register_chunk(
                            chunk_index,
                            len(data),
                        )

                    self._check_chunk_capacity(
                        len(data)
                    )

                    written = stream.write(data)

                    if written != len(data):

                        raise OSError(
                            "Incomplete file write"
                        )

                    stream.flush()

            except OSError as exc:

                self._terminate(
                    transfer,
                    FileTransferState.FAILED,
                    "File write failed",
                )

                raise FileTransferError(
                    "Unable to write file chunk"
                ) from exc

            return transfer.register_chunk(
                chunk_index,
                len(data),
            )

    def complete(
        self,
        sender_node_id: bytes,
        transfer_id: bytes,
    ) -> Path:

        with self._lock:

            self.cleanup_expired()

            transfer = self._require(
                sender_node_id,
                transfer_id,
            )

            if (
                transfer.state
                == FileTransferState.COMPLETED
            ):

                if transfer.final_path is None:

                    raise FileTransferError(
                        "Missing completed file path"
                    )

                final_path = self._checked_path(
                    transfer.final_path
                )

                if not final_path.is_file():

                    raise FileTransferError(
                        "Completed file is missing"
                    )

                return final_path

            if (
                transfer.state
                != FileTransferState.RECEIVING
            ):

                raise FileTransferError(
                    "Transfer cannot be completed"
                )

            if not transfer.all_chunks_received:

                raise FileTransferError(
                    "Missing file chunks"
                )

            transfer.transition(
                FileTransferState.VERIFYING
            )

            partial_path = self._checked_path(
                transfer.partial_path
            )

            created_directory = None

            try:

                if (
                    partial_path.stat().st_size
                    != transfer.metadata.file_size
                ):

                    raise FileTransferError(
                        "File size mismatch"
                    )

                actual_hash = sha256_file(
                    partial_path
                )

                if not hmac.compare_digest(
                    actual_hash,
                    transfer.metadata.sha256,
                ):

                    raise FileTransferError(
                        "File SHA-256 mismatch"
                    )

                sender_directory = (
                    self._checked_path(
                        self.root
                        / sender_node_id.hex()
                    )
                )

                sender_directory.mkdir(
                    exist_ok=True,
                )

                final_directory = (
                    self._transfer_directory(
                        sender_node_id,
                        transfer_id,
                    )
                )

                # Unique directory. Never reuse
                # an existing completed transfer.
                final_directory.mkdir(
                    exist_ok=False,
                )

                created_directory = final_directory

                final_path = self._checked_path(
                    final_directory
                    / transfer.metadata.filename
                )

                # Flush file contents before publishing.
                with partial_path.open("r+b") as stream:

                    stream.flush()

                    os.fsync(stream.fileno())

                # Atomic publication on filesystems
                # supporting hard links. Unlike replace(),
                # link() never overwrites a destination.
                os.link(
                    partial_path,
                    final_path,
                )

            except (
                OSError,
                FileTransferError,
            ) as exc:

                if created_directory is not None:

                    try:

                        created_directory.rmdir()

                    except OSError:

                        pass

                self._terminate(
                    transfer,
                    FileTransferState.FAILED,
                    "File verification or publication failed",
                )

                raise FileTransferError(
                    str(exc)
                ) from exc

            transfer.final_path = final_path

            transfer.transition(
                FileTransferState.COMPLETED
            )

            # Final file is already published.
            # Failure to remove the redundant partial link
            # must not turn a verified file into a failure.
            try:

                partial_path.unlink()

            except OSError:

                transfer.error = (
                    "Partial link cleanup pending"
                )

            self._prune_terminal_records()

            return final_path

    def _terminate(
        self,
        transfer: IncomingFileTransfer,
        state: FileTransferState,
        reason: str,
    ) -> None:

        if transfer.terminal:

            return

        path = self._checked_path(
            transfer.partial_path
        )

        path.unlink(
            missing_ok=True
        )

        transfer.error = reason

        transfer.transition(state)

    def abort(
        self,
        sender_node_id: bytes,
        transfer_id: bytes,
        *,
        reason: str = "Transfer aborted",
    ) -> bool:

        with self._lock:

            transfer = self._require(
                sender_node_id,
                transfer_id,
            )

            if transfer.terminal:

                return False

            self._terminate(
                transfer,
                FileTransferState.ABORTED,
                reason,
            )

            self._prune_terminal_records()

            return True

    def cleanup_expired(
        self,
        *,
        now: float | None = None,
    ) -> int:

        with self._lock:

            current = (
                time.monotonic()
                if now is None
                else now
            )

            expired = 0

            for transfer in self._transfers.values():

                if transfer.is_expired(
                    self.timeout_seconds,
                    now=current,
                ):

                    self._terminate(
                        transfer,
                        FileTransferState.EXPIRED,
                        "Transfer inactivity timeout",
                    )

                    expired += 1

            self._prune_terminal_records()

            return expired

    def list_transfers(self) -> list[dict]:

        with self._lock:

            return [
                transfer.to_dict()

                for transfer
                in self._transfers.values()
            ]

    def list_received_files(
        self,
    ) -> list[dict]:

        with self._lock:

            results = []

            for sender_dir in sorted(
                self.root.iterdir()
            ):

                if sender_dir == self.partial_dir:

                    continue

                self._checked_path(sender_dir)

                if not sender_dir.is_dir():

                    continue

                if len(sender_dir.name) != 64:

                    continue

                try:

                    sender_id = bytes.fromhex(
                        sender_dir.name
                    )

                except ValueError:

                    continue

                if len(sender_id) != 32:

                    continue

                for transfer_dir in sorted(
                    sender_dir.iterdir()
                ):

                    self._checked_path(
                        transfer_dir
                    )

                    if not transfer_dir.is_dir():

                        continue

                    if len(transfer_dir.name) != 32:

                        continue

                    try:

                        transfer_id = bytes.fromhex(
                            transfer_dir.name
                        )

                    except ValueError:

                        continue

                    if len(transfer_id) != 16:

                        continue

                    for path in sorted(
                        transfer_dir.iterdir()
                    ):

                        path = self._checked_path(
                            path
                        )

                        if not path.is_file():

                            continue

                        results.append({
                            "sender_node_id":
                                sender_dir.name,

                            "transfer_id":
                                transfer_dir.name,

                            "filename":
                                path.name,

                            "file_size":
                                path.stat().st_size,

                            "path":
                                str(path),
                        })

            return results

    def close(self) -> None:

        with self._lock:

            for transfer in self._transfers.values():

                if not transfer.terminal:

                    self._terminate(
                        transfer,
                        FileTransferState.ABORTED,
                        "File service stopped",
                    )

            self._prune_terminal_records()