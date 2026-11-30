
from __future__ import annotations

import hashlib
import sqlite3
import time
from contextlib import closing
from pathlib import Path


class ReplayStoreError(RuntimeError):
    """Не удалось сохранить решение о проверке повтора."""


class ReplayGuard:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

        try:
            # closing гарантирует закрытие соединения.
            # Внутренний with db управляет транзакцией.
            with closing(
                sqlite3.connect(self.path, timeout=5.0)
            ) as db:
                with db:
                    db.execute("PRAGMA synchronous=FULL")
                    db.execute(
                        """
                        CREATE TABLE IF NOT EXISTS processed_requests (
                            peer_node_id BLOB NOT NULL,
                            message_id BLOB NOT NULL,
                            request_digest BLOB NOT NULL,
                            first_session_id BLOB NOT NULL,
                            recorded_at INTEGER NOT NULL,
                            PRIMARY KEY (peer_node_id, message_id)
                        )
                        """
                    )

        except sqlite3.Error as exc:
            raise ReplayStoreError(
                "Cannot initialize replay database"
            ) from exc

    def register(
        self,
        *,
        peer_node_id: bytes,
        message_id: bytes,
        session_id: bytes,
        message_type: int,
        payload: bytes,
    ) -> bool:

        if (
                len(peer_node_id) != 32
                or len(message_id) != 16
                or len(session_id) not in (16, 32)
        ):
            raise ValueError(
                "Invalid identity, message or session ID length"
            )

        digest = hashlib.sha256(
            int(message_type).to_bytes(2, "big") + payload
        ).digest()

        try:
            with closing(
                sqlite3.connect(self.path, timeout=5.0)
            ) as db:
                with db:
                    db.execute("PRAGMA synchronous=FULL")

                    cursor = db.execute(
                        """
                        INSERT OR IGNORE INTO processed_requests
                        (
                            peer_node_id,
                            message_id,
                            request_digest,
                            first_session_id,
                            recorded_at
                        )
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            peer_node_id,
                            message_id,
                            digest,
                            session_id,
                            int(time.time()),
                        ),
                    )

                    first_seen = cursor.rowcount == 1

                # Транзакция завершена до закрытия соединения.
                return first_seen

        except sqlite3.Error as exc:
            raise ReplayStoreError(
                "Cannot persist replay decision"
            ) from exc
