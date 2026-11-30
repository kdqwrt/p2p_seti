import asyncio
from unittest.mock import AsyncMock

import pytest

from p2p.tunnel.e2e import E2EError, E2ESession

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    decode_e2e_message,
)

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
)

from test_tunnel_build_ake import (
    tunnel_nodes,
    build_fixed_route,
    assert_all_active,
)

from test_tunnel_data_ake import (
    trace_transmissions,
)


pytestmark = pytest.mark.asyncio


def install_e2e_handlers(nodes):
    """Регистрирует обработчики расшифрованных данных."""

    handlers = []

    for node in nodes:
        handler = AsyncMock(return_value=True)

        node.set_e2e_delivery_handler(handler)

        handlers.append(handler)

    return handlers


async def establish_e2e(nodes, tunnel):
    """Устанавливает E2E-сессию через реальную сеть."""

    session = await nodes[0].establish_tunnel_e2e(
        tunnel.tunnel_id
    )

    assert isinstance(session, E2ESession)

    assert not session.closed

    assert nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    assert nodes[4].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    return session


def assert_relays_have_no_sessions(nodes, tunnel_id):
    """Проверяет отсутствие E2E-сессий у ретрансляторов."""

    for node in nodes[1:-1]:

        assert not node.is_tunnel_e2e_established(
            tunnel_id
        )

        assert node.e2e_sessions.get(
            tunnel_id
        ) is None


def assert_packet_route(
    nodes,
    transmissions,
    packet_id,
    direction,
):
    """Проверяет прохождение пакета через все переходы."""

    packets = [
        (sender, recipient, payload)
        for sender, recipient, payload in transmissions
        if payload["packet_id"] == packet_id
    ]

    assert len(packets) == 4

    ordered_nodes = (
        nodes
        if direction == FORWARD
        else list(reversed(nodes))
    )

    expected = [
        (
            source.identity.node_id,
            destination.identity.node_id,
        )
        for source, destination in zip(
            ordered_nodes,
            ordered_nodes[1:],
        )
    ]

    actual = [
        (sender, recipient)
        for sender, recipient, _ in packets
    ]

    assert actual == expected

    expected_indexes = (
        [1, 2, 3, 4]
        if direction == FORWARD
        else [3, 2, 1, 0]
    )

    assert [
        payload["hop_index"]
        for _, _, payload in packets
    ] == expected_indexes

    assert all(
        payload["direction"] == direction
        for _, _, payload in packets
    )

    return packets


# 1. Установление реальной E2E-сессии.

async def test_real_e2e_establishment(tunnel_nodes):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    assert_all_active(nodes, tunnel)

    for node in nodes:
        assert not node.is_tunnel_e2e_established(
            tunnel.tunnel_id
        )

    source_session = await establish_e2e(
        nodes,
        tunnel,
    )

    destination_session = (
        nodes[4].e2e_sessions.get_session(
            tunnel.tunnel_id
        )
    )

    assert source_session is not destination_session

    assert source_session.transcript == (
        destination_session.transcript
    )

    assert not destination_session.closed

    assert_relays_have_no_sessions(
        nodes,
        tunnel.tunnel_id,
    )


# 2. Все четыре сообщения согласования ключей
# проходят через три ретранслятора.

async def test_real_e2e_handshake_route(
    tunnel_nodes,
    monkeypatch,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    await establish_e2e(nodes, tunnel)

    expected_phases = [
        (E2EMessageType.HELLO, FORWARD),
        (E2EMessageType.RESPONSE, BACKWARD),
        (E2EMessageType.FINISH, FORWARD),
        (E2EMessageType.READY, BACKWARD),
    ]

    assert len(transmissions) == 16

    for message_type, direction in expected_phases:

        phase = []

        for sender, recipient, payload in transmissions:

            actual_type, decoded = decode_e2e_message(
                payload["ciphertext"]
            )

            if actual_type == message_type:

                assert decoded["tunnel_id"] == (
                    tunnel.tunnel_id
                )

                phase.append(
                    (sender, recipient, payload)
                )

        assert len(phase) == 4

        packet_id = phase[0][2]["packet_id"]

        packets = assert_packet_route(
            nodes,
            transmissions,
            packet_id,
            direction,
        )

        original = packets[0][2]["ciphertext"]

        assert all(
            payload["ciphertext"] == original
            for _, _, payload in packets
        )


# 3. E2E-сессии существуют только у конечных узлов.

async def test_real_e2e_endpoint_sessions(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    await establish_e2e(nodes, tunnel)

    assert_relays_have_no_sessions(
        nodes,
        tunnel.tunnel_id,
    )

    for relay in nodes[1:-1]:

        with pytest.raises(E2EError):
            relay.e2e_sessions.get_session(
                tunnel.tunnel_id
            )


# 4–5. Передача зашифрованных данных
# в прямом и обратном направлениях.

@pytest.mark.parametrize(
    "direction",
    [FORWARD, BACKWARD],
)
async def test_real_e2e_delivery(
    tunnel_nodes,
    direction,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    await establish_e2e(nodes, tunnel)

    sender_index = (
        0 if direction == FORWARD else 4
    )

    recipient_index = (
        4 if direction == FORWARD else 0
    )

    content = "Защищённое сообщение".encode("utf-8")

    packet_id = await nodes[sender_index].send_e2e_data(
        tunnel.tunnel_id,
        content,
    )

    assert isinstance(packet_id, bytes)

    assert len(packet_id) == 16

    handlers[recipient_index].assert_awaited_once()

    entry, plaintext = (
        handlers[recipient_index].await_args.args
    )

    assert entry.tunnel_id == tunnel.tunnel_id

    assert plaintext == content

    for index, handler in enumerate(handlers):

        if index != recipient_index:
            handler.assert_not_awaited()


# 6–7. Открытый текст отсутствует
# на всех четырёх переходах.

@pytest.mark.parametrize(
    "direction",
    [FORWARD, BACKWARD],
)
async def test_real_e2e_ciphertext_on_all_hops(
    tunnel_nodes,
    monkeypatch,
    direction,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    await establish_e2e(nodes, tunnel)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    marker = (
        b"SECRET_E2E_MESSAGE_SPRINT_5_"
        b"CONFIDENTIAL_CONTENT_2026"
    )

    sender_index = (
        0 if direction == FORWARD else 4
    )

    recipient_index = (
        4 if direction == FORWARD else 0
    )

    packet_id = await nodes[sender_index].send_e2e_data(
        tunnel.tunnel_id,
        marker,
    )

    packets = assert_packet_route(
        nodes,
        transmissions,
        packet_id,
        direction,
    )

    original_ciphertext = (
        packets[0][2]["ciphertext"]
    )

    for _, _, payload in packets:

        ciphertext = payload["ciphertext"]

        assert ciphertext != marker

        assert marker not in ciphertext

        assert ciphertext == original_ciphertext

        assert payload["tunnel_id"] == (
            tunnel.tunnel_id
        )

        message_type, decoded = decode_e2e_message(
            ciphertext
        )

        assert message_type == E2EMessageType.DATA

        assert marker not in decoded["packet"]

    assert (
        handlers[recipient_index].await_args.args[1]
        == marker
    )

    assert_relays_have_no_sessions(
        nodes,
        tunnel.tunnel_id,
    )


# 8. Ретрансляторы не получают открытый текст.

async def test_real_e2e_relays_do_not_deliver(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    await establish_e2e(nodes, tunnel)

    await nodes[0].send_e2e_data(
        tunnel.tunnel_id,
        b"endpoint-only-secret",
    )

    for handler in handlers[1:-1]:
        handler.assert_not_awaited()

    handlers[4].assert_awaited_once()


# 9. Десять последовательных сообщений.

async def test_real_e2e_multiple_messages(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    source_session = await establish_e2e(
        nodes,
        tunnel,
    )

    destination_session = (
        nodes[4].e2e_sessions.get_session(
            tunnel.tunnel_id
        )
    )

    messages = [
        f"Secret message {index}".encode()
        for index in range(10)
    ]

    packet_ids = set()

    for content in messages:

        packet_id = await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            content,
        )

        packet_ids.add(packet_id)

    assert len(packet_ids) == 10

    assert handlers[4].await_count == 10

    delivered = [
        call.args[1]
        for call in handlers[4].await_args_list
    ]

    assert delivered == messages

    assert source_session.send_counter == 10

    assert destination_session.recv_counter == 10


# 10. Двусторонний обмен сообщениями.

async def test_real_e2e_bidirectional_exchange(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    source_session = await establish_e2e(
        nodes,
        tunnel,
    )

    destination_session = (
        nodes[4].e2e_sessions.get_session(
            tunnel.tunnel_id
        )
    )

    for index in range(3):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            f"request-{index}".encode(),
        )

        await nodes[4].send_e2e_data(
            tunnel.tunnel_id,
            f"response-{index}".encode(),
        )

    assert handlers[0].await_count == 3

    assert handlers[4].await_count == 3

    assert [
        call.args[1]
        for call in handlers[4].await_args_list
    ] == [
        b"request-0",
        b"request-1",
        b"request-2",
    ]

    assert [
        call.args[1]
        for call in handlers[0].await_args_list
    ] == [
        b"response-0",
        b"response-1",
        b"response-2",
    ]

    assert source_session.send_counter == 3
    assert source_session.recv_counter == 3

    assert destination_session.send_counter == 3
    assert destination_session.recv_counter == 3


# 11. Одинаковый открытый текст
# создаёт разные зашифрованные пакеты.

async def test_real_e2e_unique_ciphertexts(
    tunnel_nodes,
    monkeypatch,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    install_e2e_handlers(nodes)

    await establish_e2e(nodes, tunnel)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    content = b"identical-secret-message"

    first_id = await nodes[0].send_e2e_data(
        tunnel.tunnel_id,
        content,
    )

    second_id = await nodes[0].send_e2e_data(
        tunnel.tunnel_id,
        content,
    )

    first_packets = assert_packet_route(
        nodes,
        transmissions,
        first_id,
        FORWARD,
    )

    second_packets = assert_packet_route(
        nodes,
        transmissions,
        second_id,
        FORWARD,
    )

    first_ciphertext = (
        first_packets[0][2]["ciphertext"]
    )

    second_ciphertext = (
        second_packets[0][2]["ciphertext"]
    )

    assert first_id != second_id

    assert first_ciphertext != second_ciphertext


# 12–13. Запрет отправки данных
# до согласования ключей.

@pytest.mark.parametrize(
    "sender_index",
    [0, 4],
)
async def test_real_e2e_data_before_handshake(
    tunnel_nodes,
    monkeypatch,
    sender_index,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    with pytest.raises(E2EError):

        await nodes[sender_index].send_e2e_data(
            tunnel.tunnel_id,
            b"must-not-be-sent",
        )

    assert not transmissions

    for handler in handlers:
        handler.assert_not_awaited()


# 14. Ретранслятор не может инициировать
# согласование E2E-ключей.

async def test_real_e2e_relay_cannot_establish(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    for relay in nodes[1:-1]:

        with pytest.raises(E2EError):

            await relay.establish_tunnel_e2e(
                tunnel.tunnel_id
            )

    assert_relays_have_no_sessions(
        nodes,
        tunnel.tunnel_id,
    )


# 15. Повторный вызов establish не создаёт
# новую сессию для существующего туннеля.

async def test_real_e2e_establish_is_idempotent(
    tunnel_nodes,
    monkeypatch,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    first = await establish_e2e(
        nodes,
        tunnel,
    )

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    second = await nodes[0].establish_tunnel_e2e(
        tunnel.tunnel_id
    )

    assert first is second

    assert not transmissions


# 16. Параллельные отправки сериализуются.

async def test_real_e2e_concurrent_sends(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    await establish_e2e(nodes, tunnel)

    messages = [
        f"concurrent-message-{index}".encode()
        for index in range(5)
    ]

    packet_ids = await asyncio.gather(
        *(
            nodes[0].send_e2e_data(
                tunnel.tunnel_id,
                message,
            )
            for message in messages
        )
    )

    assert len(set(packet_ids)) == 5

    assert handlers[4].await_count == 5

    delivered = [
        call.args[1]
        for call in handlers[4].await_args_list
    ]

    assert sorted(delivered) == sorted(messages)


# 17. При деградации туннеля
# E2E-сессия становится недоступной.

async def test_real_e2e_cleanup_on_degradation(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    session = await establish_e2e(
        nodes,
        tunnel,
    )

    entry = nodes[0].tunnel_storage.require(
        tunnel.tunnel_id
    )

    entry.state_machine.mark_degraded(
        "e2e_integration_test"
    )

    nodes[0].cleanup_e2e_sessions()

    assert session.closed

    assert not nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    with pytest.raises(E2EError):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            b"inactive-tunnel-message",
        )


# 18. При остановке узла
# его E2E-сессии закрываются.

async def test_real_e2e_cleanup_on_node_stop(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    session = await establish_e2e(
        nodes,
        tunnel,
    )

    await nodes[0].stop()

    assert session.closed

    assert not nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )


# 19. Проверка диагностических журналов.

async def test_real_e2e_secure_logging(
    tunnel_nodes,
    caplog,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    install_e2e_handlers(nodes)

    marker = b"PRIVATE_E2E_LOG_TEST_SECRET_2026"

    caplog.clear()

    with caplog.at_level("INFO"):

        await establish_e2e(nodes, tunnel)

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            marker,
        )

    assert (
        "event=ake_peer_authenticated"
        in caplog.text
    )

    assert (
        "event=e2e_transport_established"
        in caplog.text
    )

    assert (
        "event=e2e_data_sent"
        in caplog.text
    )

    assert (
        "event=e2e_data_delivered"
        in caplog.text
    )

    assert (
        "event=tls_peer_authenticated"
        not in caplog.text
    )

    assert marker.decode() not in caplog.text

    assert marker.hex() not in caplog.text