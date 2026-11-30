
import asyncio

import pytest

from p2p.crypto.ake import (
    AKEError,
    AKEOptions,
    client_handshake,
    server_handshake,
)
from p2p.identity.identity import load_or_create_identity


class FakeWriter:
    """Имитирует отправку без сетевого подключения."""

    def __init__(self):
        self.data = bytearray()

    def write(self, data):
        self.data.extend(data)

    async def drain(self):
        pass


@pytest.mark.asyncio
async def test_client_handshake_total_timeout(tmp_path):
    alice = load_or_create_identity(tmp_path / "alice")
    bob = load_or_create_identity(tmp_path / "bob")

    options = AKEOptions(
        max_packet=256,
        max_message=10,
        handshake_timeout_ms=50,
    )

    # Сервер ничего не отвечает.
    reader = asyncio.StreamReader()
    writer = FakeWriter()

    with pytest.raises(
        AKEError,
        match="AKE handshake timeout",
    ):
        await client_handshake(
            reader,
            writer,
            alice,
            bob.node_id,
            options=options,
        )

    # Клиент должен успеть отправить hello.
    assert len(writer.data) > 4


@pytest.mark.asyncio
async def test_server_handshake_total_timeout(tmp_path):
    alice = load_or_create_identity(tmp_path / "alice")
    bob = load_or_create_identity(tmp_path / "bob")

    options = AKEOptions(
        max_packet=256,
        max_message=10,
        handshake_timeout_ms=50,
    )

    # Клиент не отправляет hello.
    reader = asyncio.StreamReader()
    writer = FakeWriter()

    with pytest.raises(
        AKEError,
        match="AKE handshake timeout",
    ):
        await server_handshake(
            reader,
            writer,
            bob,
            alice.node_id,
            options=options,
        )
