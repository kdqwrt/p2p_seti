import socket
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

from p2p.dht.records import (
    create_node_record,
    node_record_key,
)


ROOT = Path(__file__).resolve().parents[2]


def get_free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.asyncio
async def test_all_main_rpc_through_tls(tmp_path):
    """
    Проверяет PING, FIND_NODE, STORE, FIND_VALUE
    между двумя реальными TLS-узлами.
    """

    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

    # Узел 1 доверяет сертификату узла 2.
    client_ssl1 = create_client_identity_ssl_context(
        identity1, cert1, [cert2]
    )
    server_ssl1 = create_server_identity_ssl_context(
        identity1, cert1, [cert2]
    )

    # Узел 2 доверяет сертификату узла 1.
    client_ssl2 = create_client_identity_ssl_context(
        identity2, cert2, [cert1]
    )
    server_ssl2 = create_server_identity_ssl_context(
        identity2, cert2, [cert1]
    )

    port1 = get_free_port()
    port2 = get_free_port()

    while port2 == port1:
        port2 = get_free_port()

    config1 = replace(
        base,
        node_state_dir=str(state1),
        log_file=str(tmp_path / "node1.log"),
        listen_host="127.0.0.1",
        listen_port=port1,
        bootstrap_peers=[],
        transport_mode="tls",
        tls_peers=[],
    )

    config2 = replace(
        base,
        node_state_dir=str(state2),
        log_file=str(tmp_path / "node2.log"),
        listen_host="127.0.0.1",
        listen_port=port2,
        bootstrap_peers=[],
        transport_mode="tls",
        tls_peers=[],
    )

    node1 = Node(
        config1,
        tls_client_context=client_ssl1,
        tls_server_context=server_ssl1,
        allowed_node_ids={identity2.node_id},
    )

    node2 = Node(
        config2,
        tls_client_context=client_ssl2,
        tls_server_context=server_ssl2,
        allowed_node_ids={identity1.node_id},
    )

    # Проверяем, что оба сервера созданы с TLS.
    assert node1.server.ssl_context is not None
    assert node2.server.ssl_context is not None

    # Replay-защита должна быть активна.
    assert node1.server.replay_guard is not None
    assert node2.server.replay_guard is not None

    started1 = False
    started2 = False

    try:
        await node1.start()
        started1 = True

        await node2.start()
        started2 = True

        # ======================================
        # 1. PING через TLS
        # ======================================

        rtt = await node1.ping(
            host="127.0.0.1",
            port=port2,
            expected_node_id=identity2.node_id,
        )

        assert rtt >= 0

        print("[OK] PING/PONG over TLS 1.3")

        # ======================================
        # 2. FIND_NODE через TLS
        # ======================================

        contacts = await node1.find_node(
            contact=node2.local_contact,
            target_node_id=identity1.node_id,
        )

        assert isinstance(contacts, list)

        print("[OK] FIND_NODE over TLS 1.3")

        # ======================================
        # 3. STORE через TLS
        # ======================================

        record = create_node_record(
            identity=identity1,
            addresses=[f"127.0.0.1:{port1}"],
            sequence_number=1,
            ttl_seconds=180,
        )

        stored = await node1.store_record(
            contact=node2.local_contact,
            record=record,
        )

        assert stored is True

        key = node_record_key(record.node_id)

        # Дополнительная проверка хранилища.
        local_stored = await node2.dht_storage.get(key)

        assert local_stored == record

        print("[OK] STORE over TLS 1.3")

        # ======================================
        # 4. FIND_VALUE через TLS
        # ======================================

        found = await node1.find_value(
            contact=node2.local_contact,
            key=key,
        )

        assert found is not None
        assert found.node_id == record.node_id
        assert found.sequence_number == record.sequence_number
        assert found == record

        print("[OK] FIND_VALUE over TLS 1.3")

        print()
        print("E4-6: ALL FOUR RPC CHECKS PASSED")

    finally:
        if started2:
            await node2.stop()

        if started1:
            await node1.stop()
