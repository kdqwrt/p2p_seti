
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from p2p.dht.alias_maintenance import AliasReplicaMaintenance
from p2p.dht.alias_records import (
    alias_record_key,
    create_alias_record,
)
from p2p.identity.identity import load_or_create_identity
from p2p.routing.distance import xor_distance


@pytest.fixture
def identity(tmp_path):
    return load_or_create_identity(str(tmp_path / "node1"))


@pytest.fixture
def record(identity):
    return create_alias_record(
        identity=identity,
        alias="alice",
        sequence_number=1,
        ttl_seconds=180,
    )


@pytest.fixture
def contacts():
    return [
        SimpleNamespace(node_id=bytes([i]) * 32)
        for i in range(1, 5)
    ]


def closest(contacts, record, count=3):
    key = alias_record_key(record.alias)
    return sorted(
        contacts,
        key=lambda c: xor_distance(c.node_id, key),
    )[:count]


@pytest.mark.asyncio
async def test_all_replicas_exist(record, contacts):
    """Все три реплики существуют, восстановление не нужно."""
    find_alias = AsyncMock(return_value=[record])
    store_alias = AsyncMock(return_value=True)

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.checked == 3
    assert result.existing == 3
    assert result.repaired == 0
    assert result.confirmed == 3
    assert result.successful is True
    assert result.fully_replicated is True

    store_alias.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_replica_is_repaired(record, contacts):
    """Одна отсутствующая реплика восстанавливается."""
    selected = closest(contacts, record)
    missing_id = selected[0].node_id

    async def find_alias(contact, alias):
        assert alias == record.alias
        if contact.node_id == missing_id:
            return []
        return [record]

    store_alias = AsyncMock(return_value=True)

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.checked == 3
    assert result.existing == 2
    assert result.repaired == 1
    assert result.confirmed == 3
    assert result.successful is True
    assert result.fully_replicated is True

    store_alias.assert_awaited_once_with(
        selected[0], record
    )


@pytest.mark.asyncio
async def test_unavailable_node_does_not_stop_maintenance(
    record, contacts
):
    """Ошибка одного узла не останавливает обслуживание."""
    selected = closest(contacts, record)
    unavailable_id = selected[0].node_id
    missing_id = selected[1].node_id

    async def find_alias(contact, alias):
        if contact.node_id == unavailable_id:
            raise ConnectionError("Node unavailable")
        if contact.node_id == missing_id:
            return []
        return [record]

    store_alias = AsyncMock(return_value=True)

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.checked == 4
    assert result.existing == 2
    assert result.repaired == 1
    assert result.confirmed == 3
    assert result.successful is True
    assert result.fully_replicated is True

    store_alias.assert_awaited_once_with(
        selected[1], record
    )


@pytest.mark.asyncio
async def test_newer_version_is_not_overwritten(
    identity, record, contacts
):

    newer = create_alias_record(
        identity=identity,
        alias=record.alias,
        sequence_number=record.sequence_number + 1,
        ttl_seconds=180,
    )

    selected = closest(contacts, record)
    newer_id = selected[0].node_id

    async def find_alias(contact, alias):
        if contact.node_id == newer_id:
            return [newer]
        return [record]

    store_alias = AsyncMock(return_value=True)

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.checked == 4
    assert result.existing == 3
    assert result.repaired == 0
    assert result.confirmed == 3
    assert result.successful is True
    assert result.fully_replicated is True

    store_alias.assert_not_awaited()




@pytest.mark.asyncio
async def test_different_owner_does_not_count_as_replica(
    record, contacts, tmp_path
):
    other_identity = load_or_create_identity(
    str(tmp_path / "node2")
)
    other_record = create_alias_record(
        identity=other_identity,
        alias=record.alias,
        sequence_number=10,
        ttl_seconds=180,
    )

    selected = closest(contacts, record)
    other_owner_id = selected[0].node_id

    async def find_alias(contact, alias):
        if contact.node_id == other_owner_id:
            return [other_record]
        return [record]

    store_alias = AsyncMock(return_value=True)

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.existing == 2
    assert result.repaired == 1
    assert result.confirmed == 3
    assert result.fully_replicated is True

    store_alias.assert_awaited_once_with(
        selected[0], record
    )


@pytest.mark.asyncio
async def test_repair_preserves_original_record(record, contacts):
    """При восстановлении отправляется исходная подписанная запись."""
    find_alias = AsyncMock(return_value=[])
    sent_records = []

    async def store_alias(contact, received):
        sent_records.append(received)
        return True

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.repaired == 3
    assert result.confirmed == 3
    assert result.fully_replicated is True

    assert len(sent_records) == 3

    for sent in sent_records:
        assert sent == record
        assert sent.signature == record.signature
        assert sent.sequence_number == record.sequence_number
        assert sent.to_bytes() == record.to_bytes()


@pytest.mark.asyncio
async def test_store_failure_does_not_stop_other_repairs(
    record, contacts
):
    selected = closest(contacts, record)
    failed_id = selected[0].node_id

    find_alias = AsyncMock(return_value=[])

    async def store_alias(contact, received):
        if contact.node_id == failed_id:
            raise ConnectionError("Store failed")
        return True

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.checked == 4
    assert result.existing == 0
    assert result.repaired == 3
    assert result.confirmed == 3
    assert result.successful is True
    assert result.fully_replicated is True


@pytest.mark.asyncio
async def test_backup_node_used_when_primary_unavailable(
    record, contacts
):
    """Резервный узел заменяет недоступный основной."""
    selected = closest(contacts, record)
    unavailable_id = selected[0].node_id

    checked_ids = []
    stored_ids = []

    async def find_alias(contact, alias):
        checked_ids.append(contact.node_id)

        if contact.node_id == unavailable_id:
            raise ConnectionError("Primary unavailable")

        return []

    async def store_alias(contact, received):
        stored_ids.append(contact.node_id)
        return True

    maintenance = AliasReplicaMaintenance(
        find_alias=find_alias,
        store_alias=store_alias,
    )

    result = await maintenance.maintain(record, contacts)

    assert result.checked == 4
    assert result.existing == 0
    assert result.repaired == 3
    assert result.confirmed == 3
    assert result.successful is True
    assert result.fully_replicated is True

    assert unavailable_id not in stored_ids
    assert len(stored_ids) == 3
    assert len(checked_ids) == 4

