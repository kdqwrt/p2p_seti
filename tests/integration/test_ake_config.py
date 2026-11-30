
import asyncio

import pytest

from p2p.config import NodeConfig
from p2p.crypto.ake import (
    AKEError,
    AKEOptions,
    _read_packet,
    _write_packet,
    client_handshake,
    server_handshake,
)
from p2p.identity.identity import load_or_create_identity


def test_ake_options_are_loaded_from_json():
    config = NodeConfig.from_file("configs/node1.json")
    options = config.get_ake_options()

    assert options.max_packet == config.ake_max_packet
    assert options.max_message == config.ake_max_message
    assert (
        options.handshake_timeout_ms
        == config.ake_handshake_timeout_ms
    )


@pytest.mark.asyncio
async def test_packet_size_limit_is_applied():
    options = AKEOptions(
        max_packet=256,
        max_message=10,
        handshake_timeout_ms=1000,
    )

    class FakeWriter:
        def __init__(self):
            self.data = b""

        def write(self, data):
            self.data += data

        async def drain(self):
            pass

    writer = FakeWriter()

    await _write_packet(
        writer,
        [b"hello", b"small"],
        options,
    )

    assert writer.data

    with pytest.raises(AKEError, match="Invalid packet size"):
        await _write_packet(
            writer,
            [b"data", b"x" * 300],
            options,
        )


@pytest.mark.asyncio
async def test_packet_read_timeout_is_applied():
    options = AKEOptions(
        max_packet=256,
        max_message=10,
        handshake_timeout_ms=10,
    )

    reader = asyncio.StreamReader()

    with pytest.raises(
        AKEError,
        match="Cannot read AKE packet",
    ):
        await _read_packet(reader, options)


@pytest.mark.asyncio
async def test_real_handshake_uses_session_options(tmp_path):
    alice = load_or_create_identity(tmp_path / "alice")
    bob = load_or_create_identity(tmp_path / "bob")

    # Эти значения намеренно меньше рабочих:
    # проверяем соблюдение индивидуальных ограничений.
    options = AKEOptions(
        max_packet=256,
        max_message=10,
        handshake_timeout_ms=2000,
    )

    result = asyncio.get_running_loop().create_future()

    async def serve(reader, writer):
        try:
            session = await server_handshake(
                reader,
                writer,
                bob,
                alice.node_id,
                options=options,
            )

            if not result.done():
                result.set_result(session)

        except Exception as exc:
            if not result.done():
                result.set_exception(exc)

        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(
        serve,
        "127.0.0.1",
        0,
    )

    port = server.sockets[0].getsockname()[1]

    try:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1",
            port,
        )

        try:
            client = await client_handshake(
                reader,
                writer,
                alice,
                bob.node_id,
                options=options,
            )

            peer = await asyncio.wait_for(
                result,
                timeout=3,
            )

            assert client.session_id == peer.session_id

            packet = client.encrypt(b"1234567890")
            assert peer.decrypt(packet) == b"1234567890"

            with pytest.raises(AKEError, match="Message too large"):
                client.encrypt(b"12345678901")

            client.close()
            peer.close()

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()
