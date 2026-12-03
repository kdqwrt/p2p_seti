
from types import SimpleNamespace
from unittest.mock import AsyncMock
from dataclasses import replace
import pytest
from p2p.dht.storage import RecordRollbackError
from p2p.dht.records import create_node_record, node_record_key
from p2p.dht.storage import DHTStorage
from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    load_or_create_identity,
)
from p2p.node.node import Node
from p2p.protocol.contact import Contact


@pytest.mark.asyncio
async def test_lookup_chooses_highest_valid_version(tmp_path):
    owner = load_or_create_identity(tmp_path / "owner")
    seeker = load_or_create_identity(tmp_path / "seeker")

    records = {
        version: create_node_record(
            identity=owner,
            addresses=["127.0.0.1:9101"],
            sequence_number=version,
            ttl_seconds=300,
        )
        for version in (3, 4, 5, 7)
    }

    key = node_record_key(owner.node_id)

    storage = DHTStorage(tmp_path / "storage")
    await storage.put(records[3])

    contacts = []
    responses = {}

    for index, version in enumerate((4, 7, 5)):
        peer = load_or_create_identity(
            tmp_path / f"peer{index}"
        )

        contact = Contact(
            node_id=peer.node_id,
            identity_algorithm=IDENTITY_ALGORITHM,
            identity_public_key=peer.public_key,
            host="127.0.0.1",
            port=9200 + index,
        )

        contacts.append(contact)
        responses[contact.node_id] = records[version]

    async def fake_find_value(
        contact,
        requested_key,
        *,
        return_contacts=False,
    ):
        assert requested_key == key
        assert return_contacts is True
        return responses[contact.node_id], []

    # Изолируем алгоритм поиска от сетевого транспорта.
    node = object.__new__(Node)
    node.identity = seeker
    node.dht_storage = storage
    node.config = SimpleNamespace(
        k_bucket_size=8,
        alpha=3,
    )
    node.routing_table = SimpleNamespace(
        closest=lambda target, limit: contacts
    )
    node.find_value = AsyncMock(
        side_effect=fake_find_value
    )

    result = await node.lookup_value(key)

    assert result is not None
    assert result.sequence_number == 7

    saved = await storage.get(key)
    assert saved is not None
    assert saved.sequence_number == 7

    assert node.find_value.await_count == 3

    # Проверяем защиту от отката после обнаружения v7.
    await storage.put(records[7])

    responses = {
        contact.node_id: records[4]
        for contact in contacts
    }

    second_result = await node.lookup_value(key)

    assert second_result is not None
    assert second_result.sequence_number == 7


@pytest.mark.asyncio
async def test_lookup_rejects_invalid_signature(tmp_path):
    owner = load_or_create_identity(tmp_path / "owner")
    seeker = load_or_create_identity(tmp_path / "seeker")
    peer = load_or_create_identity(tmp_path / "peer")

    # Исходная корректная запись.
    valid_record = create_node_record(
        identity=owner,
        addresses=["127.0.0.1:9101"],
        sequence_number=5,
        ttl_seconds=300,
    )

    # Создаём запись с более высокой версией,
    # но подменяем её цифровую подпись.
    newer_record = create_node_record(
        identity=owner,
        addresses=["127.0.0.1:9102"],
        sequence_number=10,
        ttl_seconds=300,
    )

    invalid_record = replace(
        newer_record,
        signature=b"\x00" * 64,
    )

    key = node_record_key(owner.node_id)

    storage = DHTStorage(tmp_path / "storage")
    await storage.put(valid_record)

    contact = Contact(
        node_id=peer.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=peer.public_key,
        host="127.0.0.1",
        port=9201,
    )

    node = object.__new__(Node)
    node.identity = seeker
    node.dht_storage = storage
    node.config = SimpleNamespace(
        k_bucket_size=8,
        alpha=3,
    )
    node.routing_table = SimpleNamespace(
        closest=lambda target, limit: [contact]
    )

    node.find_value = AsyncMock(
        return_value=(invalid_record, [])
    )

    result = await node.lookup_value(key)

    # Поддельная версия 10 должна быть отклонена.
    assert result is not None
    assert result.sequence_number == 5
    assert result == valid_record

    # Проверяем, что хранилище тоже не изменилось.
    stored = await storage.get(key)

    assert stored == valid_record
    assert node.find_value.await_count == 1



@pytest.mark.asyncio
async def test_lookup_rejects_same_version_conflict(tmp_path):
    owner = load_or_create_identity(tmp_path / "owner")
    seeker = load_or_create_identity(tmp_path / "seeker")
    peer = load_or_create_identity(tmp_path / "peer")

    # Первая корректно подписанная запись версии 5.
    original_record = create_node_record(
        identity=owner,
        addresses=["127.0.0.1:9101"],
        sequence_number=5,
        ttl_seconds=300,
    )

    # Вторая запись имеет ту же версию 5,
    # но другое содержимое и действительную подпись.
    conflicting_record = create_node_record(
        identity=owner,
        addresses=["127.0.0.1:9102"],
        sequence_number=5,
        ttl_seconds=300,
    )

    key = node_record_key(owner.node_id)

    storage = DHTStorage(tmp_path / "storage")
    await storage.put(original_record)

    contact = Contact(
        node_id=peer.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=peer.public_key,
        host="127.0.0.1",
        port=9201,
    )

    node = object.__new__(Node)
    node.identity = seeker
    node.dht_storage = storage
    node.config = SimpleNamespace(
        k_bucket_size=8,
        alpha=3,
    )
    node.routing_table = SimpleNamespace(
        closest=lambda target, limit: [contact]
    )

    node.find_value = AsyncMock(
        return_value=(conflicting_record, [])
    )

    result = await node.lookup_value(key)

    # Конфликтующая запись не заменяет исходную.
    assert result == original_record

    # Проверяем сохранённое состояние хранилища.
    stored = await storage.get(key)

    assert stored == original_record
    assert stored.sequence_number == 5

    assert node.find_value.await_count == 1


@pytest.mark.asyncio
async def test_version_history_survives_expiration_and_restart(tmp_path):
    owner = load_or_create_identity(tmp_path / "owner")

    old_record = create_node_record(
        identity=owner,
        addresses=["127.0.0.1:9101"],
        sequence_number=4,
        ttl_seconds=300,
    )

    latest_record = create_node_record(
        identity=owner,
        addresses=["127.0.0.1:9101"],
        sequence_number=7,
        ttl_seconds=1,
    )

    key = node_record_key(owner.node_id)
    state_dir = tmp_path / "storage"

    storage = DHTStorage(state_dir)

    # Сохраняем максимальную известную версию.
    await storage.put(latest_record)

    # Имитируем истечение TTL без ожидания.
    expired = await storage.get(
        key,
        now=latest_record.expires_at,
    )

    assert expired is None

    # Имитируем перезапуск хранилища.
    restarted_storage = DHTStorage(state_dir)

    await restarted_storage.load()

    # Старая версия 4 должна быть отклонена,
    # хотя активная версия 7 уже истекла.
    with pytest.raises(RecordRollbackError):
        await restarted_storage.put(old_record)

    assert await restarted_storage.get(key) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cache_result",
    [True, False],
)
async def test_lookup_cache_modes(
    tmp_path,
    cache_result,
):
    owner = load_or_create_identity(
        tmp_path / "owner"
    )

    seeker = load_or_create_identity(
        tmp_path / "seeker"
    )

    storage = DHTStorage(
        tmp_path / "storage"
    )

    records = {
        version: create_node_record(
            identity=owner,
            addresses=["127.0.0.1:9101"],
            sequence_number=version,
            ttl_seconds=300,
        )
        for version in (4, 5, 7)
    }

    key = node_record_key(owner.node_id)

    contacts = []

    responses = {}

    for index, version in enumerate((4, 7, 5)):

        peer = load_or_create_identity(
            tmp_path / f"peer{index}"
        )

        contact = Contact(
            node_id=peer.node_id,
            identity_algorithm=IDENTITY_ALGORITHM,
            identity_public_key=peer.public_key,
            host="127.0.0.1",
            port=9200 + index,
        )

        contacts.append(contact)

        responses[contact.node_id] = (
            records[version]
        )

    async def fake_find_value(
        contact,
        requested_key,
        *,
        return_contacts=False,
    ):

        assert requested_key == key

        assert return_contacts is True

        return responses[contact.node_id], []

    node = object.__new__(Node)

    node.identity = seeker

    node.dht_storage = storage

    node.config = SimpleNamespace(
        k_bucket_size=8,
        alpha=3,
    )

    node.routing_table = SimpleNamespace(
        closest=lambda target, limit: contacts
    )

    node.find_value = AsyncMock(
        side_effect=fake_find_value
    )

    result = await node.lookup_value(
        key,
        cache_result=cache_result,
    )

    # Оба режима возвращают актуальную версию.

    assert result == records[7]

    assert node.find_value.await_count == 3

    saved = await storage.get(key)

    if cache_result:

        assert saved == records[7]

        assert await storage.count() == 1

    else:

        assert saved is None

        assert await storage.count() == 0

    # Все узлы теперь возвращают
    # устаревшую версию.

    responses = {
        contact.node_id: records[4]

        for contact in contacts
    }

    second_result = await node.lookup_value(
        key,
        cache_result=cache_result,
    )

    if cache_result:

        assert second_result == records[7]

    else:

        # Старая версия отклоняется,
        # а актуальная запись не кешировалась.

        assert second_result is None

        assert await storage.count() == 0

    # Журнал версий работает в обоих режимах.

    with pytest.raises(RecordRollbackError):

        await storage.put(records[4])

    # Последующий корректный STORE разрешён.

    await storage.put(records[7])

    assert await storage.get(key) == records[7]



@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_kind",
    ["signature", "conflict", "rollback"],
)
async def test_no_cache_lookup_rejects_invalid_record(
    tmp_path,
    invalid_kind,
):
    owner = load_or_create_identity(
        tmp_path / "owner"
    )

    seeker = load_or_create_identity(
        tmp_path / "seeker"
    )

    peer = load_or_create_identity(
        tmp_path / "peer"
    )

    valid_record = create_node_record(
        identity=owner,
        addresses=["127.0.0.1:9101"],
        sequence_number=5,
        ttl_seconds=300,
    )

    key = node_record_key(owner.node_id)

    storage = DHTStorage(
        tmp_path / "storage"
    )

    await storage.put(
        valid_record,
        cache_result=False,
    )

    if invalid_kind == "signature":

        candidate = create_node_record(
            identity=owner,
            addresses=["127.0.0.1:9102"],
            sequence_number=10,
            ttl_seconds=300,
        )

        candidate = replace(
            candidate,
            signature=b"\x00" * 64,
        )

    elif invalid_kind == "conflict":

        candidate = create_node_record(
            identity=owner,
            addresses=["127.0.0.1:9102"],
            sequence_number=5,
            ttl_seconds=300,
        )

    else:

        candidate = create_node_record(
            identity=owner,
            addresses=["127.0.0.1:9101"],
            sequence_number=4,
            ttl_seconds=300,
        )

    contact = Contact(
        node_id=peer.node_id,
        identity_algorithm=IDENTITY_ALGORITHM,
        identity_public_key=peer.public_key,
        host="127.0.0.1",
        port=9201,
    )

    node = object.__new__(Node)

    node.identity = seeker

    node.dht_storage = storage

    node.config = SimpleNamespace(
        k_bucket_size=8,
        alpha=3,
    )

    node.routing_table = SimpleNamespace(
        closest=lambda target, limit: [contact]
    )

    node.find_value = AsyncMock(
        return_value=(candidate, [])
    )

    result = await node.lookup_value(
        key,
        cache_result=False,
    )

    assert result is None

    assert await storage.get(key) is None

    assert await storage.count() == 0

    # Отклонённая запись не должна
    # повреждать журнал версий.

    await storage.put(valid_record)

    assert await storage.get(key) == valid_record

