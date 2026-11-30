
import asyncio

import pytest

from p2p.crypto.ake import (
    AKEError,
    _transcript,
    client_handshake,
    server_handshake,
)

from p2p.identity.identity import load_or_create_identity

from pathlib import Path
from p2p.config import NodeConfig


CONFIG_PATH = (
    Path(__file__).resolve().parents[2]
    / "configs"
    / "node1.json"
)

AKE_OPTIONS = NodeConfig.from_file(
    CONFIG_PATH
).get_ake_options()


def test_transcript_binds_session_id_and_roles(tmp_path):
    alice = load_or_create_identity(tmp_path / "alice")
    bob = load_or_create_identity(tmp_path / "bob")

    data = [
        alice.public_key,
        bob.public_key,
        b"a" * 32,
        b"b" * 32,
        b"c" * 32,
        b"d" * 32,
    ]

    t1 = _transcript(*data, b"1" * 32)

    assert t1 == _transcript(*data, b"1" * 32)
    assert t1 != _transcript(*data, b"2" * 32)

    assert t1 != _transcript(
        data[1],
        data[0],
        *data[2:],
        b"1" * 32,
    )


@pytest.mark.asyncio
async def test_real_ake_sessions_replay_integrity_and_close(
    tmp_path,
):
    alice = load_or_create_identity(tmp_path / "alice")
    bob = load_or_create_identity(tmp_path / "bob")

    results = asyncio.get_running_loop().create_future()

    async def serve(reader, writer):
        try:
            session = await server_handshake(
                reader,
                writer,
                bob,
                alice.node_id,
                options=AKE_OPTIONS,
            )

            if not results.done():
                results.set_result(session)

        except Exception as exc:
            if not results.done():
                results.set_exception(exc)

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
                options=AKE_OPTIONS,
            )

            peer = await asyncio.wait_for(
                results,
                timeout=3,
            )

            assert peer.session_id == client.session_id
            assert peer.transcript == client.transcript

            packet = client.encrypt(b"secret message")

            assert peer.decrypt(packet) == b"secret message"

            with pytest.raises(AKEError, match="Replay"):
                peer.decrypt(packet)

            packet2 = client.encrypt(b"another message")

            corrupted = (
                packet2[2][:-1]
                + bytes([packet2[2][-1] ^ 1])
            )

            tampered = [
                packet2[0],
                packet2[1],
                corrupted,
            ]

            with pytest.raises(
                AKEError,
                match="authentication failed",
            ):
                peer.decrypt(tampered)

            assert peer.decrypt(packet2) == b"another message"

            client.close()
            peer.close()

            with pytest.raises(AKEError, match="closed"):
                client.encrypt(b"more")

            with pytest.raises(AKEError, match="closed"):
                peer.decrypt(packet2)

        finally:
            writer.close()
            await writer.wait_closed()

    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_reconnecting_creates_new_session_id(tmp_path):
    alice = load_or_create_identity(tmp_path / "alice")
    bob = load_or_create_identity(tmp_path / "bob")

    server_sessions = []

    async def serve(reader, writer):
        try:
            session = await server_handshake(
                reader,
                writer,
                bob,
                alice.node_id,
                options=AKE_OPTIONS,
            )

            server_sessions.append(session.session_id)
            session.close()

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
        ids = []

        for _ in range(2):
            reader, writer = await asyncio.open_connection(
                "127.0.0.1",
                port,
            )

            try:
                session = await client_handshake(
                    reader,
                    writer,
                    alice,
                    bob.node_id,
                    options=AKE_OPTIONS,
                )

                ids.append(session.session_id)
                session.close()

            finally:
                writer.close()
                await writer.wait_closed()

        assert len(set(ids)) == 2
        assert ids == server_sessions

    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_wrong_expected_peer_identity_rejected(tmp_path):
    alice = load_or_create_identity(tmp_path / "alice")
    bob = load_or_create_identity(tmp_path / "bob")
    impostor = load_or_create_identity(
        tmp_path / "impostor"
    )

    server_finished = asyncio.Event()

    async def serve(reader, writer):
        try:
            with pytest.raises(
                (
                    AKEError,
                    asyncio.IncompleteReadError,
                    ConnectionError,
                )
            ):
                await server_handshake(
                    reader,
                    writer,
                    bob,
                    alice.node_id,
                    options=AKE_OPTIONS,
                )
        finally:
            server_finished.set()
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
            with pytest.raises(
                AKEError,
                match="NodeID mismatch",
            ):
                await client_handshake(
                    reader,
                    writer,
                    alice,
                    impostor.node_id,
                    options=AKE_OPTIONS,
                )

        finally:
            writer.close()
            await writer.wait_closed()

        await asyncio.wait_for(
            server_finished.wait(),
            timeout=3,
        )

    finally:
        server.close()
        await server.wait_closed()
