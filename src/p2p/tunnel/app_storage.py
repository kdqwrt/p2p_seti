from __future__ import annotations

import sqlite3
import time

from contextlib import closing
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from p2p.protocol.constants import MessageType
from p2p.tunnel.app_messages import encode_app_message


class AppStorageError(RuntimeError):
    """Ошибка хранилища сообщений."""


class AppMessageConflictError(AppStorageError):
    """Конфликт идентификаторов сообщений."""


class MessageDirection(str, Enum):
    INCOMING = "INCOMING"
    OUTGOING = "OUTGOING"


class MessageStatus(str, Enum):
    PENDING = "PENDING"
    DELIVERED = "DELIVERED"
    UNCONFIRMED = "UNCONFIRMED"
    RECEIVED = "RECEIVED"


@dataclass(frozen=True, slots=True)
class StoredMessage:
    message_id: bytes
    sender_node_id: bytes
    recipient_node_id: bytes
    content: bytes
    timestamp_ms: int
    direction: MessageDirection
    status: MessageStatus
    updated_at_ms: int

    def to_payload(self) -> dict:
        return {
            "message_id": self.message_id,
            "sender_node_id": self.sender_node_id,
            "recipient_node_id": self.recipient_node_id,
            "content": self.content,
            "timestamp_ms": self.timestamp_ms,
        }


class ApplicationMessageStorage:
    """Постоянное локальное хранилище сообщений."""

    def __init__(
        self,
        path: str | Path,
        local_node_id: bytes,
    ) -> None:

        self._validate_id(
            local_node_id,
            32,
            "NodeID",
        )

        self.path = Path(path)
        self.local_node_id = local_node_id

        try:
            self.path.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            with closing(self._connect()) as db:
                with db:
                    db.execute(
                        """
                        CREATE TABLE IF NOT EXISTS app_messages (
                            sender_node_id BLOB NOT NULL,
                            message_id BLOB NOT NULL,
                            recipient_node_id BLOB NOT NULL,
                            content BLOB NOT NULL,
                            timestamp_ms TEXT NOT NULL,
                            direction TEXT NOT NULL,
                            status TEXT NOT NULL,
                            updated_at_ms INTEGER NOT NULL,

                            PRIMARY KEY (
                                sender_node_id,
                                message_id
                            ),

                            CHECK (
                                direction IN (
                                    'INCOMING',
                                    'OUTGOING'
                                )
                            ),

                            CHECK (
                                (
                                    direction = 'INCOMING'
                                    AND status = 'RECEIVED'
                                )
                                OR
                                (
                                    direction = 'OUTGOING'
                                    AND status IN (
                                        'PENDING',
                                        'DELIVERED',
                                        'UNCONFIRMED'
                                    )
                                )
                            )
                        )
                        """
                    )

                    db.execute(
                        """
                        CREATE INDEX IF NOT EXISTS
                            idx_app_messages_timestamp
                        ON app_messages(timestamp_ms)
                        """
                    )

                    db.execute(
                        """
                        CREATE TABLE IF NOT EXISTS
                            app_storage_identity (
                                id INTEGER PRIMARY KEY
                                    CHECK (id = 1),
                                node_id BLOB NOT NULL
                            )
                        """
                    )

                    db.execute(
                        """
                        INSERT OR IGNORE INTO
                            app_storage_identity(id, node_id)
                        VALUES (1, ?)
                        """,
                        (self.local_node_id,),
                    )

                    row = db.execute(
                        """
                        SELECT node_id
                        FROM app_storage_identity
                        WHERE id = 1
                        """
                    ).fetchone()

                    if row["node_id"] != self.local_node_id:
                        raise AppStorageError(
                            "Database belongs to another node"
                        )

        except (sqlite3.Error, OSError) as exc:
            raise AppStorageError(
                "Cannot initialize application database"
            ) from exc

    def _connect(self) -> sqlite3.Connection:

        db = sqlite3.connect(
            self.path,
            timeout=5.0,
        )

        try:
            db.row_factory = sqlite3.Row

            db.execute(
                "PRAGMA synchronous=FULL"
            )

            return db

        except Exception:
            db.close()
            raise

    @staticmethod
    def _validate_id(
        value: bytes,
        size: int,
        name: str,
    ) -> None:

        if (
            not isinstance(value, bytes)
            or len(value) != size
        ):
            raise AppStorageError(
                f"Invalid {name}"
            )

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    @staticmethod
    def _to_record(
        row: sqlite3.Row,
    ) -> StoredMessage:

        return StoredMessage(
            message_id=row["message_id"],
            sender_node_id=row["sender_node_id"],
            recipient_node_id=row["recipient_node_id"],
            content=row["content"],
            timestamp_ms=int(row["timestamp_ms"]),
            direction=MessageDirection(
                row["direction"]
            ),
            status=MessageStatus(
                row["status"]
            ),
            updated_at_ms=row["updated_at_ms"],
        )

    def _validate_message(
        self,
        message: dict,
        direction: MessageDirection,
    ) -> None:

        encode_app_message(
            MessageType.APP_MESSAGE,
            message,
        )

        if direction == MessageDirection.OUTGOING:

            if (
                message["sender_node_id"]
                != self.local_node_id
            ):
                raise AppStorageError(
                    "Invalid outgoing sender"
                )

        elif direction == MessageDirection.INCOMING:

            if (
                message["recipient_node_id"]
                != self.local_node_id
            ):
                raise AppStorageError(
                    "Invalid incoming recipient"
                )

    @staticmethod
    def _check_existing(
        existing: StoredMessage,
        message: dict,
        direction: MessageDirection,
    ) -> None:

        if (
            existing.direction != direction
            or existing.recipient_node_id
            != message["recipient_node_id"]
            or existing.content != message["content"]
        ):
            raise AppMessageConflictError(
                "MessageID conflict"
            )

        if (
            direction == MessageDirection.INCOMING
            and existing.timestamp_ms
            != message["timestamp_ms"]
        ):
            raise AppMessageConflictError(
                "Message timestamp conflict"
            )

    def _save(
        self,
        message: dict,
        direction: MessageDirection,
        status: MessageStatus,
    ) -> tuple[StoredMessage, bool]:

        self._validate_message(
            message,
            direction,
        )

        try:
            with closing(self._connect()) as db:

                with db:

                    # Блокируем конкурентную запись
                    # до завершения транзакции.
                    db.execute("BEGIN IMMEDIATE")

                    row = db.execute(
                        """
                        SELECT *
                        FROM app_messages
                        WHERE sender_node_id = ?
                          AND message_id = ?
                        """,
                        (
                            message["sender_node_id"],
                            message["message_id"],
                        ),
                    ).fetchone()

                    if row is not None:

                        existing = self._to_record(
                            row
                        )

                        self._check_existing(
                            existing,
                            message,
                            direction,
                        )

                        return existing, False

                    db.execute(
                        """
                        INSERT INTO app_messages (
                            sender_node_id,
                            message_id,
                            recipient_node_id,
                            content,
                            timestamp_ms,
                            direction,
                            status,
                            updated_at_ms
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            message["sender_node_id"],
                            message["message_id"],
                            message["recipient_node_id"],
                            message["content"],
                            f"{message['timestamp_ms']:020d}",
                            direction.value,
                            status.value,
                            self._now_ms(),
                        ),
                    )

                    row = db.execute(
                        """
                        SELECT *
                        FROM app_messages
                        WHERE sender_node_id = ?
                          AND message_id = ?
                        """,
                        (
                            message["sender_node_id"],
                            message["message_id"],
                        ),
                    ).fetchone()

                    return self._to_record(row), True

        except sqlite3.Error as exc:
            raise AppStorageError(
                "Cannot save application message"
            ) from exc

    def save_outgoing(
        self,
        message: dict,
    ) -> tuple[StoredMessage, bool]:

        return self._save(
            message,
            MessageDirection.OUTGOING,
            MessageStatus.PENDING,
        )

    def save_incoming(
        self,
        message: dict,
    ) -> tuple[StoredMessage, bool]:

        return self._save(
            message,
            MessageDirection.INCOMING,
            MessageStatus.RECEIVED,
        )

    def get(
        self,
        sender_node_id: bytes,
        message_id: bytes,
    ) -> StoredMessage | None:

        self._validate_id(
            sender_node_id,
            32,
            "sender NodeID",
        )

        self._validate_id(
            message_id,
            16,
            "MessageID",
        )

        try:
            with closing(self._connect()) as db:

                row = db.execute(
                    """
                    SELECT *
                    FROM app_messages
                    WHERE sender_node_id = ?
                      AND message_id = ?
                    """,
                    (
                        sender_node_id,
                        message_id,
                    ),
                ).fetchone()

                if row is None:
                    return None

                return self._to_record(row)

        except sqlite3.Error as exc:
            raise AppStorageError(
                "Cannot read application message"
            ) from exc

    def set_outgoing_status(
        self,
        message_id: bytes,
        status: MessageStatus,
    ) -> StoredMessage:

        self._validate_id(
            message_id,
            16,
            "MessageID",
        )

        if (
            not isinstance(status, MessageStatus)
            or status not in (
                MessageStatus.PENDING,
                MessageStatus.DELIVERED,
                MessageStatus.UNCONFIRMED,
            )
        ):
            raise AppStorageError(
                "Invalid outgoing status"
            )

        try:
            with closing(self._connect()) as db:

                with db:

                    db.execute("BEGIN IMMEDIATE")

                    row = db.execute(
                        """
                        SELECT *
                        FROM app_messages
                        WHERE sender_node_id = ?
                          AND message_id = ?
                        """,
                        (
                            self.local_node_id,
                            message_id,
                        ),
                    ).fetchone()

                    if row is None:
                        raise AppStorageError(
                            "Outgoing message not found"
                        )

                    existing = self._to_record(row)

                    if (
                        existing.direction
                        != MessageDirection.OUTGOING
                    ):
                        raise AppStorageError(
                            "Message is not outgoing"
                        )

                    # Подтверждённое сообщение нельзя
                    # вернуть в неподтверждённое состояние.
                    if (
                        existing.status
                        == MessageStatus.DELIVERED
                    ):
                        return existing

                    db.execute(
                        """
                        UPDATE app_messages
                        SET status = ?,
                            updated_at_ms = ?
                        WHERE sender_node_id = ?
                          AND message_id = ?
                        """,
                        (
                            status.value,
                            self._now_ms(),
                            self.local_node_id,
                            message_id,
                        ),
                    )

                    row = db.execute(
                        """
                        SELECT *
                        FROM app_messages
                        WHERE sender_node_id = ?
                          AND message_id = ?
                        """,
                        (
                            self.local_node_id,
                            message_id,
                        ),
                    ).fetchone()

                    return self._to_record(row)

        except sqlite3.Error as exc:
            raise AppStorageError(
                "Cannot update message status"
            ) from exc

    def history(
        self,
        *,
        peer_node_id: bytes | None = None,
        direction: MessageDirection | None = None,
        limit: int = 100,
    ) -> tuple[StoredMessage, ...]:

        if (
            type(limit) is not int
            or not 1 <= limit <= 10000
        ):
            raise AppStorageError(
                "Invalid history limit"
            )

        conditions = []
        params = []

        if peer_node_id is not None:

            self._validate_id(
                peer_node_id,
                32,
                "peer NodeID",
            )

            conditions.append(
                """
                (
                    sender_node_id = ?
                    OR recipient_node_id = ?
                )
                """
            )

            params.extend(
                [peer_node_id, peer_node_id]
            )

        if direction is not None:

            if not isinstance(
                direction,
                MessageDirection,
            ):
                raise AppStorageError(
                    "Invalid message direction"
                )

            conditions.append("direction = ?")
            params.append(direction.value)

        query = "SELECT * FROM app_messages"

        if conditions:
            query += " WHERE " + " AND ".join(
                conditions
            )

        query += (
            " ORDER BY timestamp_ms DESC,"
            " sender_node_id, message_id"
            " LIMIT ?"
        )

        params.append(limit)

        try:
            with closing(self._connect()) as db:

                rows = db.execute(
                    query,
                    params,
                ).fetchall()

                return tuple(
                    self._to_record(row)
                    for row in rows
                )

        except sqlite3.Error as exc:
            raise AppStorageError(
                "Cannot read message history"
            ) from exc

    def get_unconfirmed(
        self,
        recipient_node_id: bytes,
        *,
        limit: int = 100,
    ) -> tuple[StoredMessage, ...]:
        """Возвращает неподтверждённые исходящие сообщения."""

        self._validate_id(
            recipient_node_id,
            32,
            "recipient NodeID",
        )

        if (
            type(limit) is not int
            or not 1 <= limit <= 10000
        ):
            raise AppStorageError(
                "Invalid unconfirmed messages limit"
            )

        try:

            with closing(self._connect()) as db:

                rows = db.execute(
                    """
                    SELECT *
                    FROM app_messages
                    WHERE sender_node_id = ?
                      AND recipient_node_id = ?
                      AND direction = ?
                      AND status = ?
                    ORDER BY timestamp_ms ASC,
                             message_id ASC
                    LIMIT ?
                    """,
                    (
                        self.local_node_id,
                        recipient_node_id,
                        MessageDirection.OUTGOING.value,
                        MessageStatus.UNCONFIRMED.value,
                        limit,
                    ),
                ).fetchall()

                return tuple(
                    self._to_record(row)
                    for row in rows
                )

        except sqlite3.Error as exc:

            raise AppStorageError(
                "Cannot read unconfirmed messages"
            ) from exc

    def recover_pending(self) -> int:
        """Восстанавливает статусы после остановки узла."""

        try:
            with closing(self._connect()) as db:

                with db:

                    cursor = db.execute(
                        """
                        UPDATE app_messages
                        SET status = ?,
                            updated_at_ms = ?
                        WHERE sender_node_id = ?
                          AND direction = ?
                          AND status = ?
                        """,
                        (
                            MessageStatus.UNCONFIRMED.value,
                            self._now_ms(),
                            self.local_node_id,
                            MessageDirection.OUTGOING.value,
                            MessageStatus.PENDING.value,
                        ),
                    )

                    return cursor.rowcount

        except sqlite3.Error as exc:
            raise AppStorageError(
                "Cannot recover pending messages"
            ) from exc