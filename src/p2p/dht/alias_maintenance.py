
import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from p2p.dht.alias_records import (
    AliasRecord,
    alias_record_key,
    validate_alias_record,
)
from p2p.protocol.contact import Contact
from p2p.routing.distance import xor_distance


logger = logging.getLogger(__name__)

FindAliasCallback = Callable[
    [Contact, str],
    Awaitable[list[AliasRecord]],
]

StoreAliasCallback = Callable[
    [Contact, AliasRecord],
    Awaitable[bool],
]


@dataclass(slots=True)
class AliasMaintenanceResult:
    key: bytes
    checked: int
    existing: int
    repaired: int
    confirmed: int
    required: int
    successful: bool
    fully_replicated: bool


class AliasReplicaMaintenance:
    """Проверяет и восстанавливает реплики псевдонима."""

    def __init__(
        self,
        *,
        find_alias: FindAliasCallback,
        store_alias: StoreAliasCallback,
        replication_factor: int = 3,
        required_confirmations: int = 2,
    ) -> None:
        if replication_factor <= 0:
            raise ValueError("Invalid replication_factor")

        if not 1 <= required_confirmations <= replication_factor:
            raise ValueError("Invalid required_confirmations")

        self.find_alias = find_alias
        self.store_alias = store_alias
        self.replication_factor = replication_factor
        self.required_confirmations = required_confirmations


    async def maintain(
        self,
        record: AliasRecord,
        contacts: list[Contact],
    ) -> AliasMaintenanceResult:
        validate_alias_record(record)

        key = alias_record_key(record.alias)

        unique = {
            contact.node_id: contact
            for contact in contacts
        }

        candidates = sorted(
            unique.values(),
            key=lambda contact: xor_distance(
                contact.node_id, key
            ),
        )

        checked = 0
        existing = 0
        repaired = 0
        confirmed = 0

        for contact in candidates:
            if confirmed >= self.replication_factor:
                break

            checked += 1

            try:
                remote_records = await self.find_alias(
                    contact, record.alias
                )

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                logger.warning(
                    "event=alias_replica_check_failed "
                    "peer=%s error=%s",
                    contact.node_id.hex(),
                    exc,
                )
                continue

            if any(
                remote == record
                for remote in remote_records
            ):
                existing += 1
                confirmed += 1
                continue

            # Не перезаписываем более новую версию
            # записи того же владельца.
            if any(
                remote.node_id == record.node_id
                and remote.sequence_number > record.sequence_number
                for remote in remote_records
            ):
                continue

            try:
                stored = await self.store_alias(
                    contact, record
                )

                if stored is True:
                    repaired += 1
                    confirmed += 1

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                logger.warning(
                    "event=alias_replica_repair_failed "
                    "peer=%s error=%s",
                    contact.node_id.hex(),
                    exc,
                )

        return AliasMaintenanceResult(
            key=key,
            checked=checked,
            existing=existing,
            repaired=repaired,
            confirmed=confirmed,
            required=self.required_confirmations,
            successful=(
                confirmed >= self.required_confirmations
            ),
            fully_replicated=(
                confirmed >= self.replication_factor
            ),
        )

