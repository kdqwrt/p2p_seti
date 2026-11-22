
from dataclasses import replace

import pytest

from p2p.config import NodeConfig
from p2p.node.node import Node


def test_tls_mode_rejects_missing_ssl_contexts(tmp_path):
    """Node не должен переходить на TCP при настроенном TLS."""

    config = NodeConfig(
        node_state_dir=str(tmp_path / "node"),
        listen_host="127.0.0.1",
        listen_port=9101,
        bootstrap_peers=[],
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
        transport_mode="tls",
    )

    with pytest.raises(
        ValueError,
        match="TLS transport mode requires both SSL contexts",
    ):
        Node(config)
