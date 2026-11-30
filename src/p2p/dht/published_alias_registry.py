
import asyncio
import os
import time
from pathlib import Path

from p2p.dht.alias_records import (
    AliasRecord,
    alias_record_key,
    validate_alias_record,
)


class PublishedAliasRegistry:
    """Постоянный реестр собственных опубликованных псевдонимов."""

    def __init__(self, state_dir: str | Path):
        self.directory = Path(state_dir) / "published_aliases"
        self._records: dict[bytes, AliasRecord] = {}
        self._lock = asyncio.Lock()

    def _record_path(self, key: bytes) -> Path:
        return self.directory / f"{key.hex()}.bin"

    def _pending_path(self, key: bytes) -> Path:
        return self.directory / f"{key.hex()}.pending"

    @staticmethod
    def _validate_saved(record: AliasRecord) -> None:
        # Разрешаем восстановить просроченную запись,
        # но не считаем её действующей.
        check_time = min(
            int(time.time()),
            record.expires_at - 1,
        )
        validate_alias_record(record, now=check_time)

    @staticmethod
    def _atomic_write(path: Path, data: bytes) -> None:
        temporary = path.with_name(path.name + ".tmp")

        try:
            with temporary.open("wb") as file:
                file.write(data)
                file.flush()
                os.fsync(file.fileno())

            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)

    async def add(self, record: AliasRecord) -> bool:
        validate_alias_record(record)
        key = alias_record_key(record.alias)

        async with self._lock:
            current = self._records.get(key)

            if current is not None:
                if current.node_id != record.node_id:
                    return False

                if record.sequence_number < current.sequence_number:
                    return False

                if (
                    record.sequence_number == current.sequence_number
                    and record != current
                ):
                    return False

            self.directory.mkdir(parents=True, exist_ok=True)

            self._atomic_write(
                self._record_path(key),
                record.to_bytes(),
            )
            self._records[key] = record
            return True

    async def get(self, key: bytes) -> AliasRecord | None:
        async with self._lock:
            record = self._records.get(key)

            if record is None:
                return None

            if record.expires_at <= int(time.time()):
                return None

            return record

    async def get_stored(
        self,
        key: bytes,
    ) -> AliasRecord | None:
        async with self._lock:
            return self._records.get(key)

    async def list_active(self) -> list[AliasRecord]:
        async with self._lock:
            now = int(time.time())
            return [
                record
                for record in self._records.values()
                if record.expires_at > now
            ]

    async def list_stored(self) -> list[AliasRecord]:
        async with self._lock:
            return list(self._records.values())

    async def save_pending(self, record: AliasRecord) -> None:
        validate_alias_record(record)
        key = alias_record_key(record.alias)

        async with self._lock:
            current = self._records.get(key)

            if current is not None:
                if record.node_id != current.node_id:
                    raise ValueError("Pending alias owner mismatch")

                if record.sequence_number <= current.sequence_number:
                    raise ValueError("Pending sequence is not newer")

            path = self._pending_path(key)

            if path.exists():
                existing = AliasRecord.from_bytes(
                    path.read_bytes(),
                    allow_expired=True,
                )
                self._validate_saved(existing)

                if existing.node_id != record.node_id:
                    raise ValueError("Pending alias owner mismatch")

                if record.sequence_number < existing.sequence_number:
                    raise ValueError("Pending sequence rollback")

                if (
                    record.sequence_number == existing.sequence_number
                    and record != existing
                ):
                    raise ValueError("Conflicting pending alias")

            self.directory.mkdir(parents=True, exist_ok=True)
            self._atomic_write(path, record.to_bytes())

    async def get_pending(
        self,
        key: bytes,
    ) -> AliasRecord | None:
        async with self._lock:
            path = self._pending_path(key)

            if not path.exists():
                return None

            record = AliasRecord.from_bytes(
                path.read_bytes(),
                allow_expired=True,
            )
            self._validate_saved(record)

            if alias_record_key(record.alias) != key:
                raise ValueError("Pending alias key mismatch")

            current = self._records.get(key)

            if current is not None:
                if record.node_id != current.node_id:
                    raise ValueError("Pending alias owner mismatch")

                if record.sequence_number <= current.sequence_number:
                    raise ValueError("Pending alias is not newer")

            return record

    async def clear_pending(self, key: bytes) -> None:
        async with self._lock:
            self._pending_path(key).unlink(missing_ok=True)

    async def cleanup(self) -> int:
        """Удаляет просроченные записи из активной памяти.

        Файлы сохраняются, чтобы не потерять
        sequence_number при последующей публикации.
        """
        async with self._lock:
            now = int(time.time())

            expired = [
                key
                for key, record in self._records.items()
                if record.expires_at <= now
            ]

            for key in expired:
                self._records.pop(key, None)

            return len(expired)

    async def load(self) -> int:
        async with self._lock:
            self.directory.mkdir(parents=True, exist_ok=True)

            loaded = {}

            for path in self.directory.glob("*.bin"):
                try:
                    record = AliasRecord.from_bytes(
                        path.read_bytes(),
                        allow_expired=True,
                    )
                    self._validate_saved(record)

                    key = alias_record_key(record.alias)

                    if path.name != f"{key.hex()}.bin":
                        continue

                    loaded[key] = record

                except (OSError, ValueError, TypeError, KeyError):
                    continue

            self._records = loaded
            return len(loaded)
