
import asyncio
import socket
import sys

from dataclasses import replace
from pathlib import Path

import pytest

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)

ROOT = Path(__file__).resolve().parents[2]


def get_free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.asyncio
async def test_send_ping_cli_tcp(tmp_path):
    """
    Проверяет реальный обмен PING/PONG
    между CLI-клиентом и P2P-узлом по TCP.
    """

    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    port = get_free_port()

    config = replace(
        base,
        node_state_dir=str(tmp_path / "server"),
        log_file=str(tmp_path / "server.log"),
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=[],
        transport_mode="tcp",
        tls_peers=[],
    )

    node = Node(config)

    await node.start()

    try:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(ROOT / "scripts" / "send_ping.py"),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--transport",
            "tcp",
            "--state-dir",
            str(tmp_path / "ping-client"),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(ROOT),
        )

        stdout, stderr = await asyncio.wait_for(
            process.communicate(),
            timeout=15.0,
        )

        output = stdout.decode(
            "utf-8",
            errors="replace",
        )

        errors = stderr.decode(
            "utf-8",
            errors="replace",
        )

        assert process.returncode == 0, (
            f"STDOUT:\n{output}\n"
            f"STDERR:\n{errors}"
        )

        assert "Received PONG" in output

        assert "ping_timestamp_ms" in output

        assert "Sender NodeID:" in output

    finally:
        await node.stop()



@pytest.mark.asyncio
async def test_send_ping_cli_tls(tmp_path):
    """
    Проверяет PING/PONG через TLS 1.3
    с взаимной аутентификацией Ed25519.
    """

    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    server_dir = tmp_path / "tls-server"
    client_dir = tmp_path / "tls-client"

    server_identity = load_or_create_identity(server_dir)
    client_identity = load_or_create_identity(client_dir)

    server_cert = ensure_tls_certificate(
        server_identity,
        server_dir,
    )

    client_cert = ensure_tls_certificate(
        client_identity,
        client_dir,
    )

    server_context = create_server_identity_ssl_context(
        identity=server_identity,
        cert_path=server_cert,
        trusted_certificates=[client_cert],
    )

    server_client_context = create_client_identity_ssl_context(
        identity=server_identity,
        cert_path=server_cert,
        trusted_certificates=[client_cert],
    )

    port = get_free_port()

    config = replace(
        base,
        node_state_dir=str(server_dir),
        log_file=str(tmp_path / "tls-server.log"),
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=[],
        transport_mode="tls",
        tls_peers=[],
    )

    node = Node(
        config,
        tls_client_context=server_client_context,
        tls_server_context=server_context,
        allowed_node_ids={client_identity.node_id},
    )

    await node.start()

    try:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(ROOT / "scripts" / "send_ping.py"),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--transport",
            "tls",
            "--state-dir",
            str(client_dir),
            "--client-cert",
            str(client_cert),
            "--peer-cert",
            str(server_cert),
            "--expected-node-id",
            server_identity.node_id.hex(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(ROOT),
        )

        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=15.0,
            )
        except asyncio.TimeoutError:
            process.kill()
            await process.communicate()
            raise

        output = stdout.decode(
            "utf-8",
            errors="replace",
        )

        errors = stderr.decode(
            "utf-8",
            errors="replace",
        )

        assert process.returncode == 0, (
            f"STDOUT:\n{output}\n"
            f"STDERR:\n{errors}"
        )

        assert "Received PONG" in output
        assert "ping_timestamp_ms" in output
        assert "Sender NodeID:" in output



        # Негативная проверка: неправильный NodeID сервера.
        wrong_node_id = (
            bytes([server_identity.node_id[0] ^ 1])
            + server_identity.node_id[1:]
        )

        bad_process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(ROOT / "scripts" / "send_ping.py"),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--transport",
            "tls",
            "--state-dir",
            str(client_dir),
            "--client-cert",
            str(client_cert),
            "--peer-cert",
            str(server_cert),
            "--expected-node-id",
            wrong_node_id.hex(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(ROOT),
        )

        try:
            bad_stdout, bad_stderr = await asyncio.wait_for(
                bad_process.communicate(),
                timeout=15.0,
            )
        except asyncio.TimeoutError:
            bad_process.kill()
            await bad_process.communicate()
            raise

        bad_output = bad_stdout.decode(
            "utf-8",
            errors="replace",
        )

        # Нельзя принимать сервер с чужим NodeID.
        assert bad_process.returncode != 0
        assert "Received PONG" not in bad_output


    finally:
        await node.stop()
