
import ssl
from unittest.mock import AsyncMock

import pytest

from p2p.config import NodeConfig
from p2p.node.node import Node


def make_tls_contexts():
    client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

    for context in (client, server):
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.maximum_version = ssl.TLSVersion.TLSv1_3
        context.verify_mode = ssl.CERT_REQUIRED

    return client, server


def make_config(tmp_path, bootstrap_peers):
    return NodeConfig(
        node_state_dir=str(tmp_path / "state"),
        listen_host="127.0.0.1",
        listen_port=9102,
        bootstrap_peers=bootstrap_peers,
        node_id_bits=256,
        k_bucket_size=20,
        alpha=3,
        connect_timeout_ms=1000,
        read_timeout_ms=1000,
        ping_timeout_ms=1000,
        max_frame_payload=65536,
        protocol_version=1,
        log_level="INFO",
        log_file=str(tmp_path / "node.log"),
    )


@pytest.mark.asyncio
async def test_secure_bootstrap_requires_node_id(tmp_path):
    """TLS-bootstrap без доверенного NodeID запрещён."""

    allowed_id = b"\x11" * 32

    config = make_config(
        tmp_path,
        bootstrap_peers=[
            {
                "host": "127.0.0.1",
                "port": 9101,
            }
        ],
    )

    client_ssl, server_ssl = make_tls_contexts()

    node = Node(
        config,
        tls_client_context=client_ssl,
        tls_server_context=server_ssl,
        allowed_node_ids={allowed_id},
    )

    node.ping = AsyncMock()

    with pytest.raises(
        ValueError,
        match="Secure bootstrap requires a trusted NodeID",
    ):
        await node._bootstrap()

    node.ping.assert_not_awaited()


@pytest.mark.asyncio
async def test_secure_bootstrap_rejects_unknown_node_id(tmp_path):
    """TLS-bootstrap не допускает неизвестный NodeID."""

    allowed_id = b"\x11" * 32
    unknown_id = b"\x22" * 32

    config = make_config(
        tmp_path,
        bootstrap_peers=[
            {
                "host": "127.0.0.1",
                "port": 9101,
                "node_id": unknown_id.hex(),
            }
        ],
    )

    client_ssl, server_ssl = make_tls_contexts()

    node = Node(
        config,
        tls_client_context=client_ssl,
        tls_server_context=server_ssl,
        allowed_node_ids={allowed_id},
    )

    node.ping = AsyncMock()

    with pytest.raises(
        ValueError,
        match="Bootstrap NodeID is not authorized",
    ):
        await node._bootstrap()

    node.ping.assert_not_awaited()
