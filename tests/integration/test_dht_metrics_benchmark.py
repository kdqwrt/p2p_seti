
import asyncio
import socket
import time
from dataclasses import replace
from pathlib import Path

import pytest

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.metrics.rpc_metrics import RPCMetrics
from p2p.identity.identity import load_or_create_identity
from p2p.identity.tls_identity import ensure_tls_certificate
from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)
from p2p.dht.records import create_node_record, node_record_key


ROOT = Path(__file__).resolve().parents[2]

STORE_COUNT = 20
READ_COUNT = 40
READ_CONCURRENCY = 5


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def print_stats(metrics, operation, duration):
    stats = metrics.stats(operation)
    rps = stats.successful / duration if duration > 0 else 0.0

    print(f"\n{operation}")
    print(f"Total:       {stats.total}")
    print(f"Successful:  {stats.successful}")
    print(f"Failed:      {stats.failed}")
    print(f"Duration:    {duration:.3f} s")
    print(f"Throughput:  {rps:.2f} RPS")

    if stats.mean_ms is not None:
        print(f"Mean:        {stats.mean_ms:.3f} ms")
        print(f"Median:      {stats.median_ms:.3f} ms")
        print(f"P95:         {stats.p95_ms:.3f} ms")


@pytest.mark.asyncio
async def test_dht_store_find_value_benchmark(tmp_path):
    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

    node1_port = free_port()
    node2_port = free_port()

    while node2_port == node1_port:
        node2_port = free_port()

    config1 = replace(
        base,
        node_state_dir=str(state1),
        log_file=str(tmp_path / "node1.log"),
        listen_host="127.0.0.1",
        listen_port=node1_port,
        bootstrap_peers=[],
        transport_mode="tls",
        tls_peers=[],
    )

    config2 = replace(
        base,
        node_state_dir=str(state2),
        log_file=str(tmp_path / "node2.log"),
        listen_host="127.0.0.1",
        listen_port=node2_port,
        bootstrap_peers=[],
        transport_mode="tls",
        tls_peers=[],
    )

    node1 = Node(
        config1,
        tls_client_context=create_client_identity_ssl_context(
            identity1, cert1, [cert2]
        ),
        tls_server_context=create_server_identity_ssl_context(
            identity1, cert1, [cert2]
        ),
        allowed_node_ids={identity2.node_id},
    )

    node2 = Node(
        config2,
        tls_client_context=create_client_identity_ssl_context(
            identity2, cert2, [cert1]
        ),
        tls_server_context=create_server_identity_ssl_context(
            identity2, cert2, [cert1]
        ),
        allowed_node_ids={identity1.node_id},
    )

    metrics = RPCMetrics()
    started1 = False
    started2 = False

    try:
        await node1.start()
        started1 = True

        await node2.start()
        started2 = True

        assert node1.server.ssl_context is not None
        assert node2.server.ssl_context is not None

        # 1. Последовательные обновления одной DHT-записи.
        final_record = None
        started = time.perf_counter()

        for sequence in range(1, STORE_COUNT + 1):
            record = create_node_record(
                identity=identity1,
                addresses=[f"127.0.0.1:{node1_port}"],
                sequence_number=sequence,
                ttl_seconds=180,
            )

            stored = await metrics.measure(
                "STORE",
                lambda record=record: node1.store_record(
                    contact=node2.local_contact,
                    record=record,
                ),
            )

            assert stored is True
            final_record = record

        store_duration = time.perf_counter() - started

        key = node_record_key(final_record.node_id)

        # Проверяем последнюю сохранённую версию.
        stored_record = await node2.dht_storage.get(key)
        assert stored_record == final_record

        # 2. Параллельное чтение последней версии.
        semaphore = asyncio.Semaphore(READ_CONCURRENCY)

        async def measured_read():
            async with semaphore:
                return await metrics.measure(
                    "FIND_VALUE",
                    lambda: node1.find_value(
                        contact=node2.local_contact,
                        key=key,
                    ),
                )

        started = time.perf_counter()

        results = await asyncio.gather(
            *(measured_read() for _ in range(READ_COUNT)),
            return_exceptions=True,
        )

        read_duration = time.perf_counter() - started

        print("\n========== E5-4 DHT BENCHMARK ==========")
        print_stats(metrics, "STORE", store_duration)
        print_stats(metrics, "FIND_VALUE", read_duration)
        print("========================================")

        store_stats = metrics.stats("STORE")
        read_stats = metrics.stats("FIND_VALUE")

        assert store_stats.total == STORE_COUNT
        assert store_stats.successful == STORE_COUNT
        assert store_stats.failed == 0

        assert read_stats.total == READ_COUNT
        assert read_stats.successful == READ_COUNT
        assert read_stats.failed == 0

        assert all(
            result == final_record
            for result in results
        )

    finally:
        if started2:
            await node2.stop()

        if started1:
            await node1.stop()
