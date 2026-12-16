from __future__ import annotations

import time

from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from p2p.file_transfer.messages import (
    FileMessageType,
    FileProtocolError,
    validate_file_payload,
    validate_integer,
)

from p2p.file_transfer.constants import (
    DEFAULT_MAX_FILE_SIZE,
    MAX_FILE_CHUNK_SIZE,
)


class FileTransferError(ValueError):
    """Invalid file transfer operation."""


class FileTransferState(StrEnum):

    RECEIVING = "RECEIVING"

    VERIFYING = "VERIFYING"

    COMPLETED = "COMPLETED"

    FAILED = "FAILED"

    ABORTED = "ABORTED"

    EXPIRED = "EXPIRED"


@dataclass(frozen=True, slots=True)
class FileMetadata:

    transfer_id: bytes

    filename: str

    file_size: int

    sha256: bytes

    chunk_size: int

    chunk_count: int

    def __post_init__(self) -> None:

        self.validate(
            max_file_size=2 ** 63 - 1
        )

    @classmethod
    def from_payload(
        cls,
        payload: dict,
        *,
        max_file_size: int = DEFAULT_MAX_FILE_SIZE,
        max_chunk_size: int = MAX_FILE_CHUNK_SIZE,
    ) -> FileMetadata:

        validate_file_payload(
            FileMessageType.FILE_META,
            payload,
            max_file_size=max_file_size,
            max_chunk_size=max_chunk_size,
        )

        return cls(**payload)

    def to_payload(self) -> dict:

        return {
            "transfer_id": self.transfer_id,
            "filename": self.filename,
            "file_size": self.file_size,
            "sha256": self.sha256,
            "chunk_size": self.chunk_size,
            "chunk_count": self.chunk_count,
        }

    def validate(
        self,
        *,
        max_file_size: int = DEFAULT_MAX_FILE_SIZE,
        max_chunk_size: int = MAX_FILE_CHUNK_SIZE,
    ) -> None:

        validate_file_payload(
            FileMessageType.FILE_META,
            self.to_payload(),
            max_file_size=max_file_size,
            max_chunk_size=max_chunk_size,
        )

    def expected_chunk_size(
        self,
        chunk_index: int,
    ) -> int:

        validate_integer(
            "chunk_index",
            chunk_index,
            0,
            2 ** 63 - 1,
        )

        if chunk_index >= self.chunk_count:

            raise FileProtocolError(
                "Chunk index out of range"
            )

        offset = chunk_index * self.chunk_size

        remaining = self.file_size - offset

        return min(
            self.chunk_size,
            remaining,
        )


@dataclass(slots=True)
class IncomingFileTransfer:

    sender_node_id: bytes

    metadata: FileMetadata

    partial_path: Path

    state: FileTransferState = (
        FileTransferState.RECEIVING
    )

    created_at: float = field(
        default_factory=time.monotonic
    )

    last_activity: float = field(
        default_factory=time.monotonic
    )

    received_chunks: set[int] = field(
        default_factory=set
    )

    received_bytes: int = 0

    duplicate_chunks: int = 0

    final_path: Path | None = None

    error: str | None = None

    def __post_init__(self) -> None:

        if (
            type(self.sender_node_id) is not bytes
            or len(self.sender_node_id) != 32
        ):

            raise FileTransferError(
                "Sender NodeID must be 32 bytes"
            )

    @property
    def transfer_id(self) -> bytes:

        return self.metadata.transfer_id

    @property
    def key(self) -> tuple[bytes, bytes]:

        return (
            self.sender_node_id,
            self.transfer_id,
        )

    @property
    def all_chunks_received(self) -> bool:

        return (
            len(self.received_chunks)
            == self.metadata.chunk_count

            and self.received_bytes
            == self.metadata.file_size
        )

    @property
    def progress(self) -> float:

        if self.metadata.file_size == 0:

            return 100.0

        return min(
            100.0,

            (
                self.received_bytes
                / self.metadata.file_size
            ) * 100,
        )

    @property
    def terminal(self) -> bool:

        return self.state in {
            FileTransferState.COMPLETED,
            FileTransferState.FAILED,
            FileTransferState.ABORTED,
            FileTransferState.EXPIRED,
        }

    def touch(
        self,
        now: float | None = None,
    ) -> None:

        self.last_activity = (
            time.monotonic()
            if now is None
            else now
        )

    def is_expired(
        self,
        timeout_seconds: float,
        *,
        now: float | None = None,
    ) -> bool:

        if self.terminal:

            return False

        current = (
            time.monotonic()
            if now is None
            else now
        )

        return (
            current - self.last_activity
            >= timeout_seconds
        )

    def register_chunk(
        self,
        chunk_index: int,
        size: int,
    ) -> bool:

        if self.state != FileTransferState.RECEIVING:

            raise FileTransferError(
                "Transfer is not receiving chunks"
            )

        expected_size = (
            self.metadata.expected_chunk_size(
                chunk_index
            )
        )

        if (
            type(size) is not int
            or size != expected_size
        ):

            raise FileTransferError(
                "Unexpected chunk size"
            )

        if chunk_index in self.received_chunks:

            self.duplicate_chunks += 1

            self.touch()

            return False

        self.received_chunks.add(
            chunk_index
        )

        self.received_bytes += size

        self.touch()

        return True

    def transition(
        self,
        target: FileTransferState,
    ) -> None:

        allowed = {
            FileTransferState.RECEIVING: {
                FileTransferState.VERIFYING,
                FileTransferState.FAILED,
                FileTransferState.ABORTED,
                FileTransferState.EXPIRED,
            },

            FileTransferState.VERIFYING: {
                FileTransferState.COMPLETED,
                FileTransferState.FAILED,
                FileTransferState.ABORTED,
                FileTransferState.EXPIRED,
            },

            FileTransferState.COMPLETED: set(),

            FileTransferState.FAILED: set(),

            FileTransferState.ABORTED: set(),

            FileTransferState.EXPIRED: set(),
        }

        if target not in allowed[self.state]:

            raise FileTransferError(
                f"Invalid state transition: "
                f"{self.state} -> {target}"
            )

        if (
            target == FileTransferState.VERIFYING
            and not self.all_chunks_received
        ):

            raise FileTransferError(
                "File transfer is incomplete"
            )

        if (
            target == FileTransferState.COMPLETED
            and self.final_path is None
        ):

            raise FileTransferError(
                "Completed transfer requires final path"
            )

        self.state = target

        self.touch()

    def to_dict(self) -> dict:

        return {
            "sender_node_id":
                self.sender_node_id.hex(),

            "transfer_id":
                self.transfer_id.hex(),

            "filename":
                self.metadata.filename,

            "file_size":
                self.metadata.file_size,

            "sha256":
                self.metadata.sha256.hex(),

            "chunk_size":
                self.metadata.chunk_size,

            "chunk_count":
                self.metadata.chunk_count,

            "received_chunks":
                len(self.received_chunks),

            "received_bytes":
                self.received_bytes,

            "duplicate_chunks":
                self.duplicate_chunks,

            "progress":
                self.progress,

            "state":
                self.state.value,

            "final_path":
                str(self.final_path)
                if self.final_path is not None
                else None,

            "error":
                self.error,
        }