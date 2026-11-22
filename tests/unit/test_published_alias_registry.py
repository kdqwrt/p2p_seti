
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.dht.alias_records import (
    create_alias_record,
    alias_record_key,
)
from p2p.dht.published_alias_registry import (
    PublishedAliasRegistry,
)


@pytest.fixture
def identity():
    return NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )


def make_record(identity, sequence):
    return create_alias_record(
        identity=identity,
        alias="alice",
        sequence_number=sequence,
        ttl_seconds=180,
    )


@pytest.mark.asyncio
async def test_add_and_get(tmp_path, identity):
    registry = PublishedAliasRegistry(tmp_path)
    record = make_record(identity, 1)

    assert await registry.add(record)
    assert await registry.get(alias_record_key("alice")) == record


@pytest.mark.asyncio
async def test_persistence(tmp_path, identity):
    first = PublishedAliasRegistry(tmp_path)
    record = make_record(identity, 1)

    await first.add(record)

    second = PublishedAliasRegistry(tmp_path)
    assert await second.load() == 1
    assert await second.get_stored(
        alias_record_key("alice")
    ) == record


@pytest.mark.asyncio
async def test_rollback_rejected(tmp_path, identity):
    registry = PublishedAliasRegistry(tmp_path)

    assert await registry.add(make_record(identity, 3))
    assert not await registry.add(make_record(identity, 2))


@pytest.mark.asyncio
async def test_pending_survives_restart(tmp_path, identity):
    first = PublishedAliasRegistry(tmp_path)
    old = make_record(identity, 1)
    pending = make_record(identity, 2)

    await first.add(old)
    await first.save_pending(pending)

    second = PublishedAliasRegistry(tmp_path)
    await second.load()

    key = alias_record_key("alice")

    assert await second.get_stored(key) == old
    assert await second.get_pending(key) == pending


@pytest.mark.asyncio
async def test_pending_rollback_rejected(tmp_path, identity):
    registry = PublishedAliasRegistry(tmp_path)

    await registry.add(make_record(identity, 1))
    await registry.save_pending(make_record(identity, 3))

    with pytest.raises(ValueError):
        await registry.save_pending(make_record(identity, 2))


@pytest.mark.asyncio
async def test_pending_clear(tmp_path, identity):
    registry = PublishedAliasRegistry(tmp_path)
    key = alias_record_key("alice")

    await registry.add(make_record(identity, 1))
    await registry.save_pending(make_record(identity, 2))
    await registry.clear_pending(key)

    assert await registry.get_pending(key) is None


@pytest.mark.asyncio
async def test_different_owner_rejected(tmp_path, identity):
    registry = PublishedAliasRegistry(tmp_path)

    another = NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )

    assert await registry.add(make_record(identity, 1))
    assert not await registry.add(make_record(another, 2))


@pytest.mark.asyncio
async def test_list_stored(tmp_path, identity):
    registry = PublishedAliasRegistry(tmp_path)
    record = make_record(identity, 1)

    await registry.add(record)

    assert await registry.list_stored() == [record]
