
import asyncio
from types import SimpleNamespace

import pytest

from p2p.dht.alias_replication import replicate_alias


def make_contacts(count):
    return [
        SimpleNamespace(node_id=i.to_bytes(32, "big"))
        for i in range(1, count + 1)
    ]


@pytest.mark.asyncio
async def test_successful_replication():
    contacts = make_contacts(3)

    async def store(contact, record):
        return True

    result = await replicate_alias(
        record=object(),
        contacts=contacts,
        store=store,
    )

    assert result.attempted == 3
    assert result.confirmed == 3
    assert result.successful
    assert result.fully_replicated


@pytest.mark.asyncio
async def test_replication_with_failover():
    contacts = make_contacts(4)

    async def store(contact, record):
        if contact.node_id == contacts[0].node_id:
            raise ConnectionError("Peer unavailable")
        return True

    result = await replicate_alias(
        record=object(),
        contacts=contacts,
        store=store,
    )

    assert result.attempted == 4
    assert result.confirmed == 3
    assert result.successful


@pytest.mark.asyncio
async def test_quorum_not_reached():
    contacts = make_contacts(3)

    async def store(contact, record):
        return contact.node_id == contacts[0].node_id

    result = await replicate_alias(
        record=object(),
        contacts=contacts,
        store=store,
    )

    assert result.confirmed == 1
    assert not result.successful
    assert not result.fully_replicated


@pytest.mark.asyncio
async def test_duplicate_contacts():
    contacts = make_contacts(2)

    async def store(contact, record):
        return True

    result = await replicate_alias(
        record=object(),
        contacts=[contacts[0], contacts[0], contacts[1]],
        store=store,
    )

    assert result.attempted == 2
    assert result.confirmed == 2
    assert result.successful


@pytest.mark.asyncio
async def test_cancellation_propagates():
    contacts = make_contacts(1)

    async def store(contact, record):
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await replicate_alias(
            record=object(),
            contacts=contacts,
            store=store,
        )


@pytest.mark.asyncio
async def test_invalid_quorum():
    async def store(contact, record):
        return True

    with pytest.raises(ValueError):
        await replicate_alias(
            record=object(),
            contacts=[],
            store=store,
            replication_factor=2,
            required_confirmations=3,
        )
