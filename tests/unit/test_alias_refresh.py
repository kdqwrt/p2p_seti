
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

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
from p2p.node.node import Node


@pytest.fixture
def identity():
    return NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )


@pytest.fixture
def make_node(tmp_path, identity):
    def factory():
        # Создаём объект без запуска сервера и bootstrap.
        node = object.__new__(Node)
        node.identity = identity
        node.published_alias_registry = PublishedAliasRegistry(
            tmp_path
        )
        node._alias_refresh_lock = asyncio.Lock()
        node.local_node_label = identity.node_id.hex()[:12]
        return node

    return factory


def make_record(identity, sequence=1, ttl=180):
    return create_alias_record(
        identity=identity,
        alias="alice",
        sequence_number=sequence,
        ttl_seconds=ttl,
    )


@pytest.mark.asyncio
async def test_no_refresh_before_half_ttl(
    make_node, identity
):
    node = make_node()
    record = make_record(identity)

    await node.published_alias_registry.add(record)

    node.publish_alias = AsyncMock()

    result = await node.refresh_published_alias(record)

    assert result is False
    node.publish_alias.assert_not_awaited()


@pytest.mark.asyncio
async def test_refresh_after_half_ttl(
    make_node, identity, monkeypatch
):
    node = make_node()
    record = make_record(identity)

    await node.published_alias_registry.add(record)

    # Переносим часы на вторую половину TTL.
    monkeypatch.setattr(
        "p2p.node.node.time.time",
        lambda: record.issued_at + 100,
    )

    async def publish(new_record):
        await node.published_alias_registry.add(new_record)
        return SimpleNamespace(
            successful=True,
            confirmed=3,
        )

    node.publish_alias = AsyncMock(side_effect=publish)

    result = await node.refresh_published_alias(record)

    assert result is True

    new_record = await node.published_alias_registry.get_stored(
        alias_record_key("alice")
    )

    assert new_record.sequence_number == 2
    assert new_record.node_id == record.node_id

    assert await node.published_alias_registry.get_pending(
        alias_record_key("alice")
    ) is None


@pytest.mark.asyncio
async def test_failed_publication_keeps_pending(
    make_node, identity, monkeypatch
):
    node = make_node()
    record = make_record(identity)

    await node.published_alias_registry.add(record)

    monkeypatch.setattr(
        "p2p.node.node.time.time",
        lambda: record.issued_at + 100,
    )

    node.publish_alias = AsyncMock(
        return_value=SimpleNamespace(
            successful=False,
            confirmed=1,
        )
    )

    result = await node.refresh_published_alias(record)

    assert result is False

    pending = await node.published_alias_registry.get_pending(
        alias_record_key("alice")
    )

    assert pending is not None
    assert pending.sequence_number == 2


@pytest.mark.asyncio
async def test_retry_uses_same_pending_record(
    make_node, identity, monkeypatch
):
    node = make_node()
    record = make_record(identity)

    await node.published_alias_registry.add(record)

    monkeypatch.setattr(
        "p2p.node.node.time.time",
        lambda: record.issued_at + 100,
    )

    sent_records = []

    async def publish(new_record):
        sent_records.append(new_record)

        if len(sent_records) == 1:
            return SimpleNamespace(
                successful=False,
                confirmed=1,
            )

        await node.published_alias_registry.add(new_record)

        return SimpleNamespace(
            successful=True,
            confirmed=3,
        )

    node.publish_alias = AsyncMock(side_effect=publish)

    first = await node.refresh_published_alias(record)
    second = await node.refresh_published_alias(record)

    assert first is False
    assert second is True
    assert len(sent_records) == 2

    # Повторно отправляются точно те же подписанные байты.
    assert sent_records[0].to_bytes() == sent_records[1].to_bytes()


@pytest.mark.asyncio
async def test_foreign_alias_cannot_be_refreshed(
    make_node
):
    node = make_node()

    foreign_identity = NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )

    record = make_record(foreign_identity)

    with pytest.raises(ValueError):
        await node.refresh_published_alias(record)
