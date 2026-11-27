import secrets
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
from p2p.identity.tls_peer import TLSPeerError

from p2p.protocol.constants import MessageType
from p2p.protocol.frame import Frame
from p2p.protocol.contact import Contact
from p2p.protocol.messages import (
    encode_ping,
    decode_error,
)

from p2p.dht.records import create_node_record, node_record_key
from p2p.dht.messages import encode_store_request
from p2p.transport.connection import send_request


ROOT = Path(__file__).resolve().parents[2]


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def raw_rpc(sender, receiver, frame, expected_node_id=None):
    """Отправляет исходный RPC через TLS с проверкой NodeID."""

    if expected_node_id is None:
        expected_node_id = receiver.identity.node_id

    return await send_request(
        host=receiver.local_contact.host,
        port=receiver.local_contact.port,
        frame=frame,
        connect_timeout=3,
        response_timeout=5,
        protocol_version=sender.config.protocol_version,
        max_frame_payload=sender.config.max_frame_payload,
        ssl_context=sender.tls_client_context,
        expected_node_id=expected_node_id,
    )


def make_ping(sender_contact, request_id=None):
    if request_id is None:
        request_id = secrets.token_bytes(16)

    return Frame(
        version=1,
        message_type=MessageType.PING,
        flags=0,
        request_id=request_id,
        payload=encode_ping(
            sender=sender_contact,
            timestamp_ms=123456789,
        ),
    )


def make_store(record):
    return Frame(
        version=1,
        message_type=MessageType.STORE_REQUEST,
        flags=0,
        request_id=secrets.token_bytes(16),
        payload=encode_store_request(
            node_record_key(record.node_id),
            record,
        ),
    )


def make_config(base, tmp_path, port):
    return replace(
        base,
        node_state_dir=str(tmp_path),
        log_file=str(tmp_path / "node.log"),
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=[],
        transport_mode="tls",
        tls_peers=[],
    )


@pytest.mark.asyncio
async def test_extended_tls_security_negative_suite(tmp_path):
    """
    Проверяет:
    1. Подмену ожидаемого NodeID.
    2. Подмену отправителя PING.
    3. Повреждение подписи DHT-записи.
    4. Откат DHT-записи.
    5. Повтор запроса из завершённой TLS-сессии.
    """

    base = NodeConfig.from_file(
        str(ROOT / "configs" / "node1.json")
    )

    state1 = tmp_path / "node1"
    state2 = tmp_path / "node2"
    fake_state = tmp_path / "fake"

    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)
    fake_identity = load_or_create_identity(fake_state)

    cert1 = ensure_tls_certificate(identity1, state1)
    cert2 = ensure_tls_certificate(identity2, state2)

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

    port1 = free_port()
    port2 = free_port()

    while port2 == port1:
        port2 = free_port()

    node1 = Node(
        make_config(base, state1, port1),
        tls_client_context=client_ssl1,
        tls_server_context=server_ssl1,
        allowed_node_ids={identity2.node_id},
    )

    node2 = Node(
        make_config(base, state2, port2),
        tls_client_context=client_ssl2,
        tls_server_context=server_ssl2,
        allowed_node_ids={identity1.node_id},
    )

    started1 = False
    started2 = False

    try:
        await node1.start()
        started1 = True

        await node2.start()
        started2 = True

        # Счётчик прикладных вызовов PING.
        # Нужен для проверки отсутствия побочных эффектов.
        ping_calls = []

        node2.server._dispatcher.on_ping = (
            lambda contact: ping_calls.append(contact.node_id)
        )

        # =====================================
        # 1. НЕПРАВИЛЬНЫЙ NodeID
        # =====================================

        wrong_node_id = fake_identity.node_id

        frame = make_ping(node1.local_contact)

        with pytest.raises(TLSPeerError):
            await raw_rpc(
                node1,
                node2,
                frame,
                expected_node_id=wrong_node_id,
            )

        assert ping_calls == []

        print("[OK] Wrong NodeID rejected")

        # =====================================
        # 2. ПОДМЕНА ОТПРАВИТЕЛЯ PING
        # =====================================

        # TLS-клиент — node1, но внутри PING
        # указан NodeID третьего узла.
        fake_contact = Contact(
            node_id=fake_identity.node_id,
            identity_algorithm="ed25519",
            identity_public_key=fake_identity.public_key,
            host="127.0.0.1",
            port=65535,
        )

        spoofed_ping = make_ping(fake_contact)

        response = await raw_rpc(
            node1,
            node2,
            spoofed_ping,
        )

        assert response.message_type == MessageType.ERROR

        error = decode_error(response.payload)
        assert error["code"] == "INVALID_PAYLOAD"

        assert ping_calls == []

        print("[OK] Spoofed PING sender rejected")


        # =====================================
        # 3. ПОВРЕЖДЁННАЯ ПОДПИСЬ DHT
        # =====================================

        valid_record = create_node_record(
            identity=identity1,
            addresses=[f"127.0.0.1:{port1}"],
            sequence_number=5,
            ttl_seconds=180,
        )

        key = node_record_key(valid_record.node_id)

        # Сначала формируем корректный STORE payload.
        # На этом этапе подпись ещё действительна.
        valid_payload = encode_store_request(
            key,
            valid_record,
        )

        # Находим подпись внутри сериализованного
        # сообщения и повреждаем один её байт.
        original_signature = valid_record.signature

        assert valid_payload.count(original_signature) == 1

        invalid_signature = (
            bytes([original_signature[0] ^ 0x01])
            + original_signature[1:]
        )

        corrupted_payload = valid_payload.replace(
            original_signature,
            invalid_signature,
            1,
        )

        assert corrupted_payload != valid_payload
        assert len(corrupted_payload) == len(valid_payload)

        # Создаём Frame напрямую, минуя проверку
        # подписи на стороне отправителя.
        corrupted_frame = Frame(
            version=1,
            message_type=MessageType.STORE_REQUEST,
            flags=0,
            request_id=secrets.token_bytes(16),
            payload=corrupted_payload,
        )

        # Отправляем повреждённый payload через TLS.
        response = await raw_rpc(
            node1,
            node2,
            corrupted_frame,
        )

        assert response.message_type == MessageType.ERROR

        error = decode_error(response.payload)

        assert error["code"] in {
            "INVALID_PAYLOAD",
            "INVALID_RECORD",
        }

        # Сервер не должен сохранить запись.
        assert await node2.dht_storage.get(key) is None

        print("[OK] Corrupted DHT signature rejected")


        # =====================================
        # 4. ОТКАТ ВЕРСИИ DHT
        # =====================================

        response = await raw_rpc(
            node1,
            node2,
            make_store(valid_record),
        )

        assert response.message_type == MessageType.STORE_RESPONSE

        assert await node2.dht_storage.get(key) == valid_record

        old_record = create_node_record(
            identity=identity1,
            addresses=[f"127.0.0.1:{port1}"],
            sequence_number=4,
            ttl_seconds=180,
        )

        response = await raw_rpc(
            node1,
            node2,
            make_store(old_record),
        )

        assert response.message_type == MessageType.ERROR

        error = decode_error(response.payload)
        assert error["code"] == "ROLLBACK"

        # Версия 5 не заменена версией 4.
        assert await node2.dht_storage.get(key) == valid_record

        print("[OK] DHT rollback rejected")

        # =====================================
        # 5. REPLAY МЕЖДУ TLS-СЕССИЯМИ
        # =====================================

        replay_id = secrets.token_bytes(16)

        original_ping = make_ping(
            node1.local_contact,
            request_id=replay_id,
        )

        before = len(ping_calls)

        # Первый запрос по первому TLS-соединению.
        first = await raw_rpc(
            node1,
            node2,
            original_ping,
        )

        assert first.message_type == MessageType.PONG
        assert len(ping_calls) == before + 1

        # raw_rpc вызывает send_request, который закрывает
        # TLS-соединение после получения ответа.
        # Следующий вызов создаст новую TLS-сессию.
        second = await raw_rpc(
            node1,
            node2,
            original_ping,
        )

        assert second.message_type == MessageType.ERROR

        error = decode_error(second.payload)
        assert error["code"] == "REPLAY_DETECTED"

        # Повторный прикладной вызов не состоялся.
        assert len(ping_calls) == before + 1

        print("[OK] Cross-session replay rejected")

        print()
        print("E4-7: ALL NEGATIVE SECURITY CHECKS PASSED")

    finally:
        if started2:
            await node2.stop()

        if started1:
            await node1.stop()
