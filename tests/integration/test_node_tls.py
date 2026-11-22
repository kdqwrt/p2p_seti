
import socket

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

from p2p.transport.connection import RpcError

def get_free_port():
    """Получает свободный локальный TCP-порт."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def make_config(state_dir, port, bootstrap_peers=None):
    return NodeConfig(
        node_state_dir=str(state_dir),
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=bootstrap_peers or [],
        node_id_bits=256,
        k_bucket_size=20,
        alpha=3,
        connect_timeout_ms=3000,
        read_timeout_ms=3000,
        ping_timeout_ms=3000,
        max_frame_payload=65536,
        protocol_version=1,
        log_level="INFO",
        log_file=str(state_dir / "node.log"),
    )


@pytest.mark.asyncio
async def test_two_nodes_communicate_over_tls(tmp_path):
    """Два настоящих узла устанавливают TLS и выполняют RPC."""

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    port1 = get_free_port()
    port2 = get_free_port()

    while port2 == port1:
        port2 = get_free_port()

    # Постоянные идентичности узлов.
    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

    # Каждый узел доверяет сертификату другого.
    client_ssl1 = create_client_identity_ssl_context(
        identity1, cert1, [cert2]
    )
    server_ssl1 = create_server_identity_ssl_context(
        identity1, cert1, [cert2]
    )

    client_ssl2 = create_client_identity_ssl_context(
        identity2, cert2, [cert1]
    )
    server_ssl2 = create_server_identity_ssl_context(
        identity2, cert2, [cert1]
    )

    config1 = make_config(state1, port1)

    # Второй узел знает доверенный NodeID первого.
    config2 = make_config(
        state2,
        port2,
        bootstrap_peers=[
            {
                "host": "127.0.0.1",
                "port": port1,
                "node_id": identity1.node_id.hex(),
            }
        ],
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

    node1_started = False
    node2_started = False

    try:
        # Запускаем первый узел.
        await node1.start()
        node1_started = True

        # Второй узел выполняет TLS-bootstrap.
        await node2.start()
        node2_started = True

        # Проверяем, что bootstrap обнаружил N1.
        contact1 = node2.routing_table.get_contact(
            identity1.node_id
        )

        assert contact1 is not None
        assert contact1.node_id == identity1.node_id

        # Проверяем защищённый PING.
        rtt = await node2.ping(
            host="127.0.0.1",
            port=port1,
            expected_node_id=identity1.node_id,
        )

        assert rtt >= 0

        # Проверяем защищённый FIND_NODE.
        contacts = await node2.find_node(
            contact=contact1,
            target_node_id=identity2.node_id,
        )

        assert isinstance(contacts, list)


        # Создаём подписанную DHT-запись второго узла.
        record = create_node_record(
            identity=identity2,
            addresses=[f"127.0.0.1:{port2}"],
            sequence_number=1,
            ttl_seconds=60,
        )

        # Node 2 сохраняет запись на Node 1 через TLS.
        stored = await node2.store_record(
            contact=contact1,
            record=record,
        )

        assert stored is True

        # Node 2 запрашивает запись у Node 1 через TLS.
        key = node_record_key(record.node_id)

        found_record = await node2.find_value(
            contact=contact1,
            key=key,
        )

        # Полученная запись должна совпадать с отправленной.
        assert found_record is not None
        assert found_record == record


    finally:
        if node2_started:
            await node2.stop()

        if node1_started:
            await node1.stop()



@pytest.mark.asyncio
async def test_three_nodes_replicate_over_tls(tmp_path):


    states = [
        tmp_path / "node1",
        tmp_path / "node2",
        tmp_path / "node3",
    ]

    ports = []
    while len(ports) < 3:
        port = get_free_port()
        if port not in ports:
            ports.append(port)

    identities = [
        load_or_create_identity(state)
        for state in states
    ]

    certificates = [
        ensure_tls_certificate(identity, state)
        for identity, state in zip(identities, states)
    ]

    nodes = []

    for i in range(3):
        identity = identities[i]

        # Каждый участник доверяет двум остальным.
        other_indices = [
            j for j in range(3) if j != i
        ]

        trusted_certs = [
            certificates[j] for j in other_indices
        ]

        allowed_ids = {
            identities[j].node_id
            for j in other_indices
        }

        client_ssl = create_client_identity_ssl_context(
            identity,
            certificates[i],
            trusted_certs,
        )

        server_ssl = create_server_identity_ssl_context(
            identity,
            certificates[i],
            trusted_certs,
        )

        # Node 2 и Node 3 подключаются к Node 1.
        bootstrap_peers = []

        if i != 0:
            bootstrap_peers = [
                {
                    "host": "127.0.0.1",
                    "port": ports[0],
                    "node_id": identities[0].node_id.hex(),
                }
            ]

        config = make_config(
            states[i],
            ports[i],
            bootstrap_peers=bootstrap_peers,
        )

        node = Node(
            config,
            tls_client_context=client_ssl,
            tls_server_context=server_ssl,
            allowed_node_ids=allowed_ids,
        )

        nodes.append(node)

    started_nodes = []

    try:
        for node in nodes:
            await node.start()
            started_nodes.append(node)

        node1, node2, node3 = nodes

        # Node 2 узнаёт Node 3 через защищённый PING.
        await node2.ping(
            host="127.0.0.1",
            port=ports[2],
            expected_node_id=identities[2].node_id,
        )

        # Создаём подписанную запись Node 2.
        record = create_node_record(
            identity=identities[1],
            addresses=[f"127.0.0.1:{ports[1]}"],
            sequence_number=1,
            ttl_seconds=60,
        )

        # Публикуем запись через механизм репликации DHT.
        result = await node2.publish_record(record)

        # Две удалённые реплики должны подтвердить запись.
        assert result.successful is True
        assert result.confirmed >= 2

        key = node_record_key(record.node_id)

        # Проверяем запись непосредственно на Node 1.
        stored1 = await node1.dht_storage.get(key)

        # Проверяем запись непосредственно на Node 3.
        stored3 = await node3.dht_storage.get(key)

        assert stored1 == record
        assert stored3 == record

        # Дополнительно читаем обе реплики через TLS RPC.
        contact1 = node2.routing_table.get_contact(
            identities[0].node_id
        )
        contact3 = node2.routing_table.get_contact(
            identities[2].node_id
        )

        assert contact1 is not None
        assert contact3 is not None

        found1 = await node2.find_value(contact1, key)
        found3 = await node2.find_value(contact3, key)

        assert found1 == record
        assert found3 == record


        # Временно отключаем Node 3.
        await node3.stop()
        started_nodes.remove(node3)

        # Node 3 недоступен, но первая реплика
        # должна оставаться доступной через TLS.
        available_record = await node2.find_value(
            contact1,
            key,
        )

        assert available_record == record

        # Проверяем, что Node 3 действительно
        # недоступен после остановки.
        with pytest.raises((OSError, RpcError)):
            await node2.find_value(
                contact3,
                key,
            )

        # Перезапускаем Node 3 с прежней
        # идентичностью и хранилищем.
        await node3.start()
        started_nodes.append(node3)

        # Проверяем защищённое подключение
        # после перезапуска.
        rtt = await node2.ping(
            host="127.0.0.1",
            port=ports[2],
            expected_node_id=identities[2].node_id,
        )

        assert rtt >= 0

        # Запись должна сохраниться после
        # перезапуска Node 3.
        recovered_record = await node2.find_value(
            contact3,
            key,
        )

        assert recovered_record == record


        # Проверяем восстановление действительно потерянной реплики.

        # 1. Останавливаем Node 3.
        await node3.stop()
        started_nodes.remove(node3)

        # 2. Находим файл опубликованной записи.
        record_path = (
            node3.dht_storage.directory
            / f"{key.hex()}.json"
        )

        assert record_path.exists()

        # Удаляем только файл записи.
        # Журнал версий в каталоге versions не трогаем.
        record_path.unlink()

        assert not record_path.exists()

        # 3. Перезапускаем Node 3.
        # Метод load() очистит оперативный кэш.
        await node3.start()
        started_nodes.append(node3)

        # 4. Проверяем, что запись действительно потеряна.
        missing_record = await node3.dht_storage.get(key)

        assert missing_record is None

        # Проверяем отсутствие записи через TLS.
        missing_over_tls = await node2.find_value(
            contact3,
            key,
        )

        assert missing_over_tls is None

        # 5. Запускаем обслуживание опубликованных записей.
        await node2.maintain_published_records()

        # 6. Проверяем автоматическое восстановление.
        repaired_record = await node3.dht_storage.get(key)

        assert repaired_record == record

        # Проверяем получение восстановленной записи через TLS.
        repaired_over_tls = await node2.find_value(
            contact3,
            key,
        )

        assert repaired_over_tls == record

        # Запись должна снова существовать на диске.
        assert record_path.exists()






    finally:
        for node in reversed(started_nodes):
            await node.stop()
