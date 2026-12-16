
import asyncio
import hashlib
import os

import pytest

from p2p.file_transfer.manager import (
    FileTransferManager,
    FileAckTimeout,
    FileTransferRejected,
)

from p2p.file_transfer.messages import (
    FileMessageType,
    decode_file_message,
    encode_file_message,
)

from p2p.file_transfer.models import (
    FileTransferError,
)

from p2p.file_transfer.storage import (
    FileTransferStorage,
)


NODE_A = b"\x01" * 32

NODE_B = b"\x02" * 32

NODE_C = b"\x03" * 32


CHUNK_SIZE = 1024


class TestLink:
    """In-memory link for manager unit tests."""

    __test__ = False

    def __init__(
        self,
        tmp_path,
        *,
        ack_timeout_ms=1000,
        max_retries=2,
        receiver_max_file_size=1024 * 1024,
    ):

        self.messages = []

        self.drop_once = set()

        self.drop_always = set()

        self.dropped = set()

        self.transform = None

        self.sender = FileTransferManager(
            storage=FileTransferStorage(
                tmp_path / "sender"
            ),
            send=self.send_from_a,
            chunk_size=CHUNK_SIZE,
            ack_timeout_ms=ack_timeout_ms,
            max_retries=max_retries,
        )

        self.receiver = FileTransferManager(
            storage=FileTransferStorage(
                tmp_path / "receiver",
                max_file_size=receiver_max_file_size,
            ),
            send=self.send_from_b,
            chunk_size=CHUNK_SIZE,
            ack_timeout_ms=ack_timeout_ms,
            max_retries=max_retries,
        )

    async def _deliver(
        self,
        sender,
        destination,
        manager,
        data,
    ):

        message_type, payload = (
            decode_file_message(data)
        )

        self.messages.append(
            (
                sender,
                destination,
                message_type,
                payload,
            )
        )

        if message_type in self.drop_always:

            return

        if (
            message_type in self.drop_once
            and message_type not in self.dropped
        ):

            self.dropped.add(
                message_type
            )

            return

        if self.transform is not None:

            data = self.transform(
                sender,
                message_type,
                payload,
                data,
            )

        await manager.handle_message(
            sender,
            data,
        )

    async def send_from_a(
        self,
        destination,
        data,
    ):

        assert destination == NODE_B

        await self._deliver(
            NODE_A,
            NODE_B,
            self.receiver,
            data,
        )

    async def send_from_b(
        self,
        destination,
        data,
    ):

        assert destination == NODE_A

        await self._deliver(
            NODE_B,
            NODE_A,
            self.sender,
            data,
        )

    async def close(self):

        await self.sender.close()

        await self.receiver.close()


@pytest.mark.asyncio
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
        49152,
        100000,
    ],
)
async def test_successful_file_transfer(
    tmp_path,
    size,
):

    link = TestLink(tmp_path)

    source = tmp_path / "example.bin"

    data = os.urandom(size)

    source.write_bytes(data)

    try:

        result = await link.sender.send_file(
            NODE_B,
            source,
        )

        assert result.successful

        assert result.file_size == size

        assert result.sha256 == (
            hashlib.sha256(data).digest()
        )

        assert (
            result.acknowledged_chunks
            == result.chunk_count
        )

        assert result.retries == 0

        received = (
            link.receiver.list_received_files()
        )

        assert len(received) == 1

        from pathlib import Path

        destination = Path(
            received[0]["path"]
        )

        assert destination.read_bytes() == data

        assert result.duration_ms >= 0

        assert result.goodput_bps >= 0

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_unicode_filename(tmp_path):

    link = TestLink(tmp_path)

    source = tmp_path / "Отчёт 2026.txt"

    source.write_text(
        "Контрольная передача файла",
        encoding="utf-8",
    )

    try:

        result = await link.sender.send_file(
            NODE_B,
            source,
        )

        assert result.successful

        received = (
            link.receiver.list_received_files()
        )

        assert (
            received[0]["filename"]
            == source.name
        )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_missing_source(tmp_path):

    link = TestLink(tmp_path)

    try:

        with pytest.raises(FileTransferError):

            await link.sender.send_file(
                NODE_B,
                tmp_path / "missing.bin",
            )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_directory_not_a_file(tmp_path):

    link = TestLink(tmp_path)

    try:

        with pytest.raises(FileTransferError):

            await link.sender.send_file(
                NODE_B,
                tmp_path,
            )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_sender_file_size_limit(tmp_path):

    link = TestLink(tmp_path)

    source = tmp_path / "example.bin"

    source.write_bytes(
        b"x" * 100
    )

    link.sender.max_file_size = 99

    try:

        with pytest.raises(FileTransferError):

            await link.sender.send_file(
                NODE_B,
                source,
            )

        assert (
            link.receiver.list_received_files()
            == []
        )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_receiver_file_size_limit(tmp_path):

    link = TestLink(
        tmp_path,
        receiver_max_file_size=10,
    )

    source = tmp_path / "example.bin"

    source.write_bytes(
        b"x" * 11
    )

    try:

        with pytest.raises(
            FileTransferRejected
        ):

            await link.sender.send_file(
                NODE_B,
                source,
            )

        assert (
            link.receiver.list_received_files()
            == []
        )

    finally:

        await link.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message_type",
    [
        FileMessageType.FILE_META_ACK,
        FileMessageType.FILE_CHUNK_ACK,
        FileMessageType.FILE_COMPLETE_ACK,
    ],
)
async def test_lost_ack_recovery(
    tmp_path,
    message_type,
):

    link = TestLink(tmp_path)

    link.drop_once.add(
        message_type
    )

    source = tmp_path / "example.bin"

    source.write_bytes(
        os.urandom(2500)
    )

    try:

        result = await link.sender.send_file(
            NODE_B,
            source,
        )

        assert result.successful

        assert result.retries == 1

        received = (
            link.receiver.list_received_files()
        )

        assert len(received) == 1

        transfers = (
            link.receiver.list_transfers()
        )

        assert len(transfers) == 1

        if (
            message_type
            == FileMessageType.FILE_CHUNK_ACK
        ):

            assert (
                transfers[0]["duplicate_chunks"]
                == 1
            )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_retry_limit(tmp_path):

    link = TestLink(
        tmp_path,
        ack_timeout_ms=30,
        max_retries=2,
    )

    link.drop_always.add(
        FileMessageType.FILE_META_ACK
    )

    source = tmp_path / "example.bin"

    source.write_bytes(b"hello")

    try:

        with pytest.raises(FileAckTimeout):

            await link.sender.send_file(
                NODE_B,
                source,
            )

        metadata_requests = [
            item

            for item in link.messages

            if (
                item[2]
                == FileMessageType.FILE_META
            )
        ]

        assert len(metadata_requests) == 3

        assert (
            link.receiver.storage.active_count
            == 0
        )

        assert not list(
            link.receiver.storage.partial_dir.glob(
                "*.part"
            )
        )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_corrupted_chunk(tmp_path):

    link = TestLink(tmp_path)

    source = tmp_path / "example.bin"

    source.write_bytes(
        b"x" * 2048
    )

    def corrupt(
        sender,
        message_type,
        payload,
        encoded,
    ):

        if (
            sender == NODE_A
            and message_type
            == FileMessageType.FILE_CHUNK
            and payload["chunk_index"] == 0
        ):

            altered = dict(payload)

            altered["data"] = (
                b"y" + payload["data"][1:]
            )

            return encode_file_message(
                message_type,
                altered,
            )

        return encoded

    link.transform = corrupt

    try:

        with pytest.raises(
            FileTransferRejected
        ):

            await link.sender.send_file(
                NODE_B,
                source,
            )

        assert (
            link.receiver.list_received_files()
            == []
        )

        assert not list(
            link.receiver.storage.partial_dir.glob(
                "*.part"
            )
        )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_wrong_complete_hash(tmp_path):

    link = TestLink(tmp_path)

    source = tmp_path / "example.bin"

    source.write_bytes(b"hello")

    def alter_ack(
        sender,
        message_type,
        payload,
        encoded,
    ):

        if (
            sender == NODE_B

            and message_type
            == FileMessageType.FILE_COMPLETE_ACK

            and payload["accepted"]
        ):

            altered = dict(payload)

            altered["sha256"] = b"\xff" * 32

            return encode_file_message(
                message_type,
                altered,
            )

        return encoded

    link.transform = alter_ack

    try:

        with pytest.raises(
            FileTransferError,
            match="Remote SHA-256 mismatch",
        ):

            await link.sender.send_file(
                NODE_B,
                source,
            )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_unsolicited_ack_ignored(tmp_path):

    link = TestLink(tmp_path)

    encoded = encode_file_message(
        FileMessageType.FILE_META_ACK,
        {
            "transfer_id": b"x" * 16,
            "accepted": True,
            "reason": "",
        },
    )

    try:

        result = await (
            link.sender.handle_message(
                NODE_C,
                encoded,
            )
        )

        assert result is False

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_ack_from_wrong_peer(tmp_path):

    storage = FileTransferStorage(
        tmp_path / "node"
    )

    manager = None

    async def send(peer, encoded):

        message_type, payload = (
            decode_file_message(
                encoded
            )
        )

        if (
            message_type
            == FileMessageType.FILE_META
        ):

            forged = encode_file_message(
                FileMessageType.FILE_META_ACK,
                {
                    "transfer_id":
                        payload["transfer_id"],

                    "accepted": True,

                    "reason": "",
                },
            )

            accepted = await (
                manager.handle_message(
                    NODE_C,
                    forged,
                )
            )

            assert accepted is False

    manager = FileTransferManager(
        storage=storage,
        send=send,
        chunk_size=1024,
        ack_timeout_ms=20,
        max_retries=1,
    )

    source = tmp_path / "example.bin"

    source.write_bytes(b"hello")

    try:

        with pytest.raises(FileAckTimeout):

            await manager.send_file(
                NODE_B,
                source,
            )

    finally:

        await manager.close()


@pytest.mark.asyncio
async def test_ack_wrong_chunk_index(tmp_path):

    link = TestLink(
        tmp_path,
        ack_timeout_ms=20,
        max_retries=1,
    )

    source = tmp_path / "example.bin"

    source.write_bytes(b"hello")

    def alter_ack(
        sender,
        message_type,
        payload,
        encoded,
    ):

        if (
            sender == NODE_B

            and message_type
            == FileMessageType.FILE_CHUNK_ACK
        ):

            altered = dict(payload)

            altered["chunk_index"] += 1

            return encode_file_message(
                message_type,
                altered,
            )

        return encoded

    link.transform = alter_ack

    try:

        with pytest.raises(FileAckTimeout):

            await link.sender.send_file(
                NODE_B,
                source,
            )

        assert (
            link.receiver.list_received_files()
            == []
        )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_repeated_file_names(tmp_path):

    link = TestLink(tmp_path)

    source = tmp_path / "same.bin"

    try:

        source.write_bytes(b"first")

        first = await link.sender.send_file(
            NODE_B,
            source,
        )

        source.write_bytes(b"second")

        second = await link.sender.send_file(
            NODE_B,
            source,
        )

        assert first.successful

        assert second.successful

        assert (
            first.transfer_id
            != second.transfer_id
        )

        received = (
            link.receiver.list_received_files()
        )

        assert len(received) == 2

        from pathlib import Path

        contents = {
            Path(item["path"]).read_bytes()

            for item in received
        }

        assert contents == {
            b"first",
            b"second",
        }

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_result_metrics(tmp_path):

    link = TestLink(tmp_path)

    source = tmp_path / "example.bin"

    source.write_bytes(
        b"x" * 2500
    )

    try:

        result = await link.sender.send_file(
            NODE_B,
            source,
        )

        metrics = result.to_dict()

        assert metrics["successful"] is True

        assert metrics["file_size"] == 2500

        assert metrics["chunk_count"] == 3

        assert metrics["acknowledged_chunks"] == 3

        assert metrics["duration_ms"] > 0

        assert metrics["goodput_mbps"] > 0

        assert metrics["goodput_bps"] == pytest.approx(
            2500 * 8
            / (metrics["duration_ms"] / 1000)
        )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_cleanup_expired(tmp_path):

    link = TestLink(tmp_path)

    transfer_id = b"x" * 16

    metadata = encode_file_message(
        FileMessageType.FILE_META,
        {
            "transfer_id": transfer_id,
            "filename": "test.bin",
            "file_size": 5,

            "sha256":
                hashlib.sha256(b"hello").digest(),

            "chunk_size": 1024,

            "chunk_count": 1,
        },
    )

    try:

        await link.receiver.handle_message(
            NODE_A,
            metadata,
        )

        transfer = link.receiver.storage.get(
            NODE_A,
            transfer_id,
        )

        transfer.last_activity -= 1000

        assert (
            await link.receiver.cleanup_expired()
            == 1
        )

        assert not transfer.partial_path.exists()

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_closed_manager(tmp_path):

    link = TestLink(tmp_path)

    source = tmp_path / "example.bin"

    source.write_bytes(b"hello")

    try:

        await link.sender.close()

        with pytest.raises(
            FileTransferError,
            match="closed",
        ):

            await link.sender.send_file(
                NODE_B,
                source,
            )

    finally:

        await link.close()


@pytest.mark.asyncio
async def test_close_cancels_pending_transfer(
    tmp_path,
):

    link = TestLink(
        tmp_path,
        ack_timeout_ms=1000,
    )

    link.drop_always.add(
        FileMessageType.FILE_META_ACK
    )

    source = tmp_path / "example.bin"

    source.write_bytes(b"hello")

    task = asyncio.create_task(
        link.sender.send_file(
            NODE_B,
            source,
        )
    )

    try:

        async with asyncio.timeout(2.0):

            while not link.sender._pending:

                await asyncio.sleep(0.01)

        await link.sender.close()

        assert task.done()

        assert task.cancelled()

        assert not link.sender._pending

        assert not link.sender._outgoing

    finally:

        await link.close()