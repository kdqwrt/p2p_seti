from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
import secrets
import time

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path

from p2p.file_transfer.constants import (
    DEFAULT_FILE_CHUNK_SIZE,
    DEFAULT_MAX_FILE_SIZE,
    DEFAULT_FILE_ACK_TIMEOUT_MS,
    DEFAULT_FILE_MAX_RETRIES,
    DEFAULT_MAX_ACTIVE_TRANSFERS,
    MIN_FILE_CHUNK_SIZE,
    MAX_FILE_CHUNK_SIZE,
)

from p2p.file_transfer.messages import (
    FileMessageType,
    FileProtocolError,
    calculate_chunk_count,
    validate_filename,
    encode_file_message,
    decode_file_message,
)

from p2p.file_transfer.models import (
    FileMetadata,
    FileTransferError,
)

from p2p.file_transfer.storage import (
    FileTransferStorage,
    validate_sender_node_id,
)


logger = logging.getLogger(__name__)


SendCallback = Callable[
    [bytes, bytes],
    Awaitable[None],
]


class FileAckTimeout(FileTransferError):
    """Expected file acknowledgement was not received."""


class FileTransferRejected(FileTransferError):
    """Remote endpoint rejected the file operation."""


@dataclass(frozen=True, slots=True)
class FileTransferResult:

    transfer_id: bytes

    peer_node_id: bytes

    filename: str

    file_size: int

    sha256: bytes

    chunk_count: int

    acknowledged_chunks: int

    retries: int

    duration_ms: float

    @property
    def successful(self) -> bool:

        return (
            self.acknowledged_chunks
            == self.chunk_count
        )

    @property
    def goodput_bps(self) -> float:

        if self.duration_ms <= 0:

            return 0.0

        return (
            self.file_size * 8
            / (self.duration_ms / 1000)
        )

    @property
    def goodput_mbps(self) -> float:

        return self.goodput_bps / 1_000_000

    def to_dict(self) -> dict:

        return {
            "transfer_id":
                self.transfer_id.hex(),

            "peer_node_id":
                self.peer_node_id.hex(),

            "filename":
                self.filename,

            "file_size":
                self.file_size,

            "sha256":
                self.sha256.hex(),

            "chunk_count":
                self.chunk_count,

            "acknowledged_chunks":
                self.acknowledged_chunks,

            "retries":
                self.retries,

            "duration_ms":
                self.duration_ms,

            "goodput_bps":
                self.goodput_bps,

            "goodput_mbps":
                self.goodput_mbps,

            "successful":
                self.successful,
        }


@dataclass(slots=True)
class PendingFileAck:

    peer_node_id: bytes

    transfer_id: bytes

    message_type: FileMessageType

    chunk_index: int | None

    future: asyncio.Future


class FileTransferManager:
    """Coordinate authenticated file transfers."""

    def __init__(
        self,
        *,
        storage: FileTransferStorage,
        send: SendCallback,
        chunk_size: int = DEFAULT_FILE_CHUNK_SIZE,
        max_file_size: int = DEFAULT_MAX_FILE_SIZE,
        ack_timeout_ms: int = (
            DEFAULT_FILE_ACK_TIMEOUT_MS
        ),
        max_retries: int = DEFAULT_FILE_MAX_RETRIES,
        max_active_transfers: int = (
            DEFAULT_MAX_ACTIVE_TRANSFERS
        ),
    ) -> None:

        if not callable(send):

            raise FileTransferError(
                "Invalid send callback"
            )

        limits = {
            "chunk_size": chunk_size,
            "max_file_size": max_file_size,
            "ack_timeout_ms": ack_timeout_ms,
            "max_retries": max_retries,
            "max_active_transfers":
                max_active_transfers,
        }

        for name, value in limits.items():

            if type(value) is not int or value <= 0:

                raise FileTransferError(
                    f"Invalid manager setting: {name}"
                )

        if not (
            MIN_FILE_CHUNK_SIZE
            <= chunk_size
            <= MAX_FILE_CHUNK_SIZE
        ):

            raise FileTransferError(
                "Invalid manager chunk size"
            )

        if max_file_size > 2 ** 63 - 1:

            raise FileTransferError(
                "Invalid maximum file size"
            )

        if max_retries > 100:

            raise FileTransferError(
                "Too many allowed retries"
            )

        self.storage = storage

        self._send = send

        self.chunk_size = chunk_size

        self.max_file_size = max_file_size

        self.ack_timeout = ack_timeout_ms / 1000

        self.max_retries = max_retries

        self.max_active_transfers = (
            max_active_transfers
        )

        self._closed = False

        self._ack_tasks: set[asyncio.Task] = set()

        self._max_ack_tasks = max(
            32,
            max_active_transfers * 4,
        )

        self._pending: dict[
            tuple[
                bytes,
                bytes,
                FileMessageType,
                int | None,
            ],
            PendingFileAck,
        ] = {}

        self._outgoing: set[
            tuple[bytes, bytes]
        ] = set()

        self._outgoing_tasks: set[
            asyncio.Task
        ] = set()

    @staticmethod
    def _ack_key(
        peer_node_id: bytes,
        transfer_id: bytes,
        message_type: FileMessageType,
        chunk_index: int | None = None,
    ) -> tuple:

        return (
            peer_node_id,
            transfer_id,
            message_type,
            chunk_index,
        )

    def _require_open(self) -> None:

        if self._closed:

            raise FileTransferError(
                "File transfer manager is closed"
            )

    async def _send_message(
        self,
        peer_node_id: bytes,
        message_type: FileMessageType,
        payload: dict,
    ) -> None:

        self._require_open()

        encoded = encode_file_message(
            message_type,
            payload,
            max_file_size=self.max_file_size,
            max_chunk_size=MAX_FILE_CHUNK_SIZE,
        )

        await self._send(
            peer_node_id,
            encoded,
        )

    async def _exchange(
        self,
        peer_node_id: bytes,
        request_type: FileMessageType,
        response_type: FileMessageType,
        payload: dict,
        *,
        chunk_index: int | None = None,
    ) -> tuple[dict, int]:

        self._require_open()

        transfer_id = payload["transfer_id"]

        key = self._ack_key(
            peer_node_id,
            transfer_id,
            response_type,
            chunk_index,
        )

        if key in self._pending:

            raise FileTransferError(
                "Acknowledgement already pending"
            )

        loop = asyncio.get_running_loop()

        future = loop.create_future()

        pending = PendingFileAck(
            peer_node_id=peer_node_id,
            transfer_id=transfer_id,
            message_type=response_type,
            chunk_index=chunk_index,
            future=future,
        )

        self._pending[key] = pending

        retries = 0

        try:

            for attempt in range(
                self.max_retries + 1
            ):

                self._require_open()

                if future.done():

                    response = future.result()

                else:

                    try:

                        # The timeout includes sending
                        # and waiting for the ACK.
                        async with asyncio.timeout(
                            self.ack_timeout
                        ):

                            await self._send_message(
                                peer_node_id,
                                request_type,
                                payload,
                            )

                            response = await (
                                asyncio.shield(
                                    future
                                )
                            )

                    except asyncio.CancelledError:

                        raise

                    except (
                        TimeoutError,
                        OSError,
                        ConnectionError,
                    ) as exc:

                        if future.done():

                            response = future.result()

                        else:

                            if (
                                attempt
                                >= self.max_retries
                            ):

                                raise FileAckTimeout(
                                    "File acknowledgement "
                                    "was not received"
                                ) from exc

                            retries += 1

                            logger.warning(
                                "event=file_ack_retry "
                                "peer=%s transfer_id=%s "
                                "message_type=%s "
                                "attempt=%d",
                                peer_node_id.hex(),
                                transfer_id.hex(),
                                request_type.name,
                                attempt + 1,
                            )

                            continue

                if response["accepted"] is not True:

                    raise FileTransferRejected(
                        response["reason"]
                        or "Remote file operation rejected"
                    )

                return response, retries

            raise FileAckTimeout(
                "File acknowledgement timeout"
            )

        finally:

            self._pending.pop(
                key,
                None,
            )

            if not future.done():

                future.cancel()

    def _handle_ack(
        self,
        peer_node_id: bytes,
        message_type: FileMessageType,
        payload: dict,
    ) -> bool:

        key = self._ack_key(
            peer_node_id,
            payload["transfer_id"],
            message_type,
            payload.get("chunk_index"),
        )

        pending = self._pending.get(key)

        if pending is None:

            return False

        if pending.future.done():

            return False

        pending.future.set_result(
            payload
        )

        return True

    @staticmethod
    def _safe_reason(
        reason: Exception,
    ) -> str:

        # Do not expose local filesystem paths,
        # private state or raw exception messages.
        if isinstance(
            reason,
            FileProtocolError,
        ):

            return "Invalid file protocol data"

        if isinstance(
            reason,
            FileTransferError,
        ):

            return "File operation rejected"

        if isinstance(
            reason,
            OSError,
        ):

            return "Local file operation failed"

        return "File service error"

    async def handle_message(
        self,
        peer_node_id: bytes,
        encoded: bytes,
    ) -> bool:
        """
        Process data from an authenticated E2E peer.

        peer_node_id must be obtained from the
        verified tunnel endpoint, not the payload.
        """

        self._require_open()

        validate_sender_node_id(
            peer_node_id
        )

        message_type, payload = (
            decode_file_message(
                encoded,

                # Enforce local incoming limits
                # in metadata and storage handling.
                max_file_size=2 ** 63 - 1,

                max_chunk_size=MAX_FILE_CHUNK_SIZE,
            )
        )

        if message_type in {
            FileMessageType.FILE_META_ACK,
            FileMessageType.FILE_CHUNK_ACK,
            FileMessageType.FILE_COMPLETE_ACK,
        }:

            return self._handle_ack(
                peer_node_id,
                message_type,
                payload,
            )

        if (
            message_type
            == FileMessageType.FILE_META
        ):

            await self._handle_metadata(
                peer_node_id,
                payload,
            )

            return True

        if (
            message_type
            == FileMessageType.FILE_CHUNK
        ):

            await self._handle_chunk(
                peer_node_id,
                payload,
            )

            return True

        if (
            message_type
            == FileMessageType.FILE_COMPLETE
        ):

            await self._handle_complete(
                peer_node_id,
                payload,
            )

            return True

        if (
            message_type
            == FileMessageType.FILE_ABORT
        ):

            await self._handle_abort(
                peer_node_id,
                payload,
            )

            return True

        raise FileProtocolError(
            "Unsupported file message"
        )
    async def _send_response(
        self,
        peer_node_id: bytes,
        message_type: FileMessageType,
        payload: dict,
    ) -> None:
        """Send a response without blocking incoming RPC."""

        try:

            async with asyncio.timeout(
                self.ack_timeout
            ):

                await self._send_message(
                    peer_node_id,
                    message_type,
                    payload,
                )

        except asyncio.CancelledError:

            raise

        except Exception:

            logger.warning(
                "event=file_response_send_failed "
                "peer=%s transfer_id=%s "
                "message_type=%s",
                peer_node_id.hex(),
                payload["transfer_id"].hex(),
                message_type.name,
            )

    async def _schedule_response(
        self,
        peer_node_id: bytes,
        message_type: FileMessageType,
        payload: dict,
    ) -> None:

        self._require_open()

        if (
            len(self._ack_tasks)
            >= self._max_ack_tasks
        ):

            raise FileTransferError(
                "Too many pending file responses"
            )

        task = asyncio.create_task(
            self._send_response(
                peer_node_id,
                message_type,
                payload,
            )
        )

        self._ack_tasks.add(task)

        task.add_done_callback(
            self._ack_tasks.discard
        )

    async def _handle_metadata(
        self,
        peer_node_id: bytes,
        payload: dict,
    ) -> None:

        accepted = False

        reason = ""

        try:

            metadata = FileMetadata.from_payload(
                payload,
                max_file_size=self.storage.max_file_size,
                max_chunk_size=self.storage.max_chunk_size,
            )

            await asyncio.to_thread(
                self.storage.begin,
                peer_node_id,
                metadata,
            )

            accepted = True

            logger.info(
                "event=file_metadata_accepted "
                "peer=%s transfer_id=%s "
                "size=%d chunks=%d",
                peer_node_id.hex(),
                metadata.transfer_id.hex(),
                metadata.file_size,
                metadata.chunk_count,
            )

        except (
            FileProtocolError,
            FileTransferError,
            OSError,
        ) as exc:

            reason = self._safe_reason(exc)

        await self._schedule_response(
            peer_node_id,
            FileMessageType.FILE_META_ACK,
            {
                "transfer_id":
                    payload["transfer_id"],

                "accepted":
                    accepted,

                "reason":
                    reason,
            },
        )

    async def _handle_chunk(
        self,
        peer_node_id: bytes,
        payload: dict,
    ) -> None:

        accepted = False

        reason = ""

        try:

            new_chunk = await asyncio.to_thread(
                self.storage.write_chunk,
                peer_node_id,
                payload["transfer_id"],
                payload["chunk_index"],
                payload["data"],
            )

            accepted = True

            logger.debug(
                "event=file_chunk_received "
                "peer=%s transfer_id=%s "
                "chunk_index=%d duplicate=%s",
                peer_node_id.hex(),
                payload["transfer_id"].hex(),
                payload["chunk_index"],
                not new_chunk,
            )

        except (
            FileProtocolError,
            FileTransferError,
            OSError,
        ) as exc:

            reason = self._safe_reason(exc)

        await self._schedule_response(
            peer_node_id,
            FileMessageType.FILE_CHUNK_ACK,
            {
                "transfer_id":
                    payload["transfer_id"],

                "chunk_index":
                    payload["chunk_index"],

                "accepted":
                    accepted,

                "reason":
                    reason,
            },
        )

    async def _handle_complete(
        self,
        peer_node_id: bytes,
        payload: dict,
    ) -> None:

        accepted = False

        digest = None

        reason = ""

        transfer_id = payload[
            "transfer_id"
        ]

        try:

            await asyncio.to_thread(
                self.storage.complete,
                peer_node_id,
                transfer_id,
            )

            transfer = self.storage.get(
                peer_node_id,
                transfer_id,
            )

            if transfer is None:

                raise FileTransferError(
                    "Completed transfer unavailable"
                )

            digest = transfer.metadata.sha256

            accepted = True

            logger.info(
                "event=file_transfer_completed "
                "peer=%s transfer_id=%s "
                "size=%d chunks=%d "
                "duplicates=%d sha256=%s",
                peer_node_id.hex(),
                transfer_id.hex(),
                transfer.metadata.file_size,
                transfer.metadata.chunk_count,
                transfer.duplicate_chunks,
                digest.hex(),
            )

        except (
            FileProtocolError,
            FileTransferError,
            OSError,
        ) as exc:

            reason = self._safe_reason(exc)

        await self._schedule_response(
            peer_node_id,
            FileMessageType.FILE_COMPLETE_ACK,
            {
                "transfer_id":
                    transfer_id,

                "accepted":
                    accepted,

                "sha256":
                    digest,

                "reason":
                    reason,
            },
        )

    async def _handle_abort(
        self,
        peer_node_id: bytes,
        payload: dict,
    ) -> None:

        try:

            await asyncio.to_thread(
                self.storage.abort,
                peer_node_id,
                payload["transfer_id"],
                reason="Remote transfer aborted",
            )

        except FileTransferError:

            # Unknown or previously removed transfer.
            pass

    @staticmethod
    def _prepare_file(
        stream,
        filename: str,
        transfer_id: bytes,
        chunk_size: int,
        max_file_size: int,
    ) -> FileMetadata:

        initial_stat = os.fstat(
            stream.fileno()
        )

        file_size = initial_stat.st_size

        if not 0 <= file_size <= max_file_size:

            raise FileTransferError(
                "File exceeds configured size limit"
            )

        digest = hashlib.sha256()

        total = 0

        while True:

            block = stream.read(
                1024 * 1024
            )

            if not block:

                break

            total += len(block)

            if total > max_file_size:

                raise FileTransferError(
                    "File exceeds configured size limit"
                )

            digest.update(block)

        final_stat = os.fstat(
            stream.fileno()
        )

        if (
            total != file_size
            or initial_stat.st_size
            != final_stat.st_size
            or initial_stat.st_mtime_ns
            != final_stat.st_mtime_ns
        ):

            raise FileTransferError(
                "Source file changed during hashing"
            )

        stream.seek(0)

        return FileMetadata(
            transfer_id=transfer_id,
            filename=filename,
            file_size=file_size,
            sha256=digest.digest(),
            chunk_size=chunk_size,
            chunk_count=calculate_chunk_count(
                file_size,
                chunk_size,
            ),
        )

    async def send_file(
        self,
        peer_node_id: bytes,
        path: str | Path,
    ) -> FileTransferResult:

        self._require_open()

        validate_sender_node_id(
            peer_node_id
        )

        source = Path(path)

        if not source.is_file():

            raise FileTransferError(
                "Source file does not exist"
            )

        filename = validate_filename(
            source.name
        )

        if (
            len(self._outgoing)
            >= self.max_active_transfers
        ):

            raise FileTransferError(
                "Too many outgoing transfers"
            )

        transfer_id = secrets.token_bytes(
            16
        )

        transfer_key = (
            peer_node_id,
            transfer_id,
        )

        self._outgoing.add(
            transfer_key
        )

        current_task = asyncio.current_task()

        if current_task is not None:

            self._outgoing_tasks.add(
                current_task
            )

        started_at = time.perf_counter()

        retries = 0

        acknowledged = 0

        metadata_sent = False

        try:

            with source.open("rb") as stream:

                metadata = await asyncio.to_thread(
                    self._prepare_file,
                    stream,
                    filename,
                    transfer_id,
                    self.chunk_size,
                    self.max_file_size,
                )

                # Mark before exchange: the receiver
                # may accept META even if ACK is lost.
                metadata_sent = True

                _, count = await self._exchange(
                    peer_node_id,
                    FileMessageType.FILE_META,
                    FileMessageType.FILE_META_ACK,
                    metadata.to_payload(),
                )

                retries += count

                sent_digest = hashlib.sha256()

                for index in range(
                    metadata.chunk_count
                ):

                    self._require_open()

                    expected_size = (
                        metadata.expected_chunk_size(
                            index
                        )
                    )

                    data = await asyncio.to_thread(
                        stream.read,
                        expected_size,
                    )

                    if len(data) != expected_size:

                        raise FileTransferError(
                            "Source file changed "
                            "during transfer"
                        )

                    sent_digest.update(data)

                    _, count = await self._exchange(
                        peer_node_id,
                        FileMessageType.FILE_CHUNK,
                        FileMessageType.FILE_CHUNK_ACK,
                        {
                            "transfer_id":
                                transfer_id,

                            "chunk_index":
                                index,

                            "data":
                                data,
                        },
                        chunk_index=index,
                    )

                    retries += count

                    acknowledged += 1

                additional = await asyncio.to_thread(
                    stream.read,
                    1,
                )

                if additional:

                    raise FileTransferError(
                        "Source file grew during transfer"
                    )

                if not hmac.compare_digest(
                    sent_digest.digest(),
                    metadata.sha256,
                ):

                    raise FileTransferError(
                        "Source file content changed"
                    )

                response, count = (
                    await self._exchange(
                        peer_node_id,
                        FileMessageType.FILE_COMPLETE,
                        FileMessageType.FILE_COMPLETE_ACK,
                        {
                            "transfer_id":
                                transfer_id,
                        },
                    )
                )

                retries += count

                if not hmac.compare_digest(
                    response["sha256"],
                    metadata.sha256,
                ):

                    raise FileTransferError(
                        "Remote SHA-256 mismatch"
                    )

            duration_ms = (
                time.perf_counter() - started_at
            ) * 1000

            result = FileTransferResult(
                transfer_id=transfer_id,
                peer_node_id=peer_node_id,
                filename=metadata.filename,
                file_size=metadata.file_size,
                sha256=metadata.sha256,
                chunk_count=metadata.chunk_count,
                acknowledged_chunks=acknowledged,
                retries=retries,
                duration_ms=duration_ms,
            )

            logger.info(
                "event=file_send_completed "
                "peer=%s transfer_id=%s "
                "bytes=%d chunks=%d retries=%d "
                "duration_ms=%.3f goodput_mbps=%.6f",
                peer_node_id.hex(),
                transfer_id.hex(),
                result.file_size,
                result.chunk_count,
                result.retries,
                result.duration_ms,
                result.goodput_mbps,
            )

            return result

        except asyncio.CancelledError:

            if metadata_sent:

                await self._abort_best_effort(
                    peer_node_id,
                    transfer_id,
                )

            raise

        except Exception:

            if metadata_sent:

                await self._abort_best_effort(
                    peer_node_id,
                    transfer_id,
                )

            raise

        finally:

            self._outgoing.discard(
                transfer_key
            )

            if current_task is not None:

                self._outgoing_tasks.discard(
                    current_task
                )

    async def _abort_best_effort(
        self,
        peer_node_id: bytes,
        transfer_id: bytes,
    ) -> None:

        if self._closed:

            return

        try:

            async with asyncio.timeout(
                min(
                    self.ack_timeout,
                    5.0,
                )
            ):

                await self._send_message(
                    peer_node_id,
                    FileMessageType.FILE_ABORT,
                    {
                        "transfer_id":
                            transfer_id,

                        "reason":
                            "Transfer interrupted",
                    },
                )

        except Exception:

            logger.warning(
                "event=file_abort_unconfirmed "
                "peer=%s transfer_id=%s",
                peer_node_id.hex(),
                transfer_id.hex(),
            )

    async def cleanup_expired(
        self,
    ) -> int:

        return await asyncio.to_thread(
            self.storage.cleanup_expired
        )

    def list_transfers(
        self,
    ) -> list[dict]:

        return self.storage.list_transfers()

    def list_received_files(
        self,
    ) -> list[dict]:

        return self.storage.list_received_files()

    async def close(self) -> None:

        if self._closed:

            return

        self._closed = True

        current = asyncio.current_task()

        tasks = [
            task

            for task in self._outgoing_tasks

            if (
                task is not current
                and not task.done()
            )
        ]

        for task in tasks:

            task.cancel()

        if tasks:

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        for pending in self._pending.values():

            if not pending.future.done():

                pending.future.cancel()

        ack_tasks = tuple(
            self._ack_tasks
        )

        for task in ack_tasks:

            task.cancel()

        if ack_tasks:

            await asyncio.gather(
                *ack_tasks,
                return_exceptions=True,
            )

        self._ack_tasks.clear()

        self._pending.clear()

        await asyncio.to_thread(
            self.storage.close
        )