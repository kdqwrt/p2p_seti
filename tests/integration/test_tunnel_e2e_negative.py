from unittest.mock import AsyncMock

import pytest

from p2p.protocol.constants import MessageType
from p2p.tunnel.e2e import E2EError
from p2p.tunnel.data_plane import TunnelDataError

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    encode_e2e_message,
    decode_e2e_message,
)

from test_tunnel_build_ake import (
    tunnel_nodes,
    build_fixed_route,
)

from test_tunnel_e2e_ake import (
    establish_e2e,
    install_e2e_handlers,
    assert_relays_have_no_sessions,
)

from test_tunnel_data_ake import (
    trace_transmissions,
)


pytestmark = pytest.mark.asyncio


def change_byte(data):
    """Изменяет последний байт."""

    return data[:-1] + bytes([data[-1] ^ 1])


def install_tampering(
    node,
    monkeypatch,
    target_type,
    field,
):
    """Имитирует вредоносный ретранслятор."""

    plane = node.tunnel_data_plane
    original_send = plane.send

    async def send(contact, message_type, payload):

        if message_type == MessageType.TUNNEL_DATA:

            e2e_type, decoded = decode_e2e_message(
                payload["ciphertext"]
            )

            if e2e_type == target_type:

                decoded = dict(decoded)

                decoded[field] = change_byte(
                    decoded[field]
                )

                payload = dict(payload)

                payload["ciphertext"] = (
                    encode_e2e_message(
                        e2e_type,
                        decoded,
                    )
                )

        return await original_send(
            contact,
            message_type,
            payload,
        )

    monkeypatch.setattr(
        plane,
        "send",
        send,
    )


# 1–3. Подмена шифротекста каждым ретранслятором.

@pytest.mark.parametrize(
    "relay_index",
    [1, 2, 3],
)
async def test_tampered_ciphertext_rejected(
    tunnel_nodes,
    monkeypatch,
    relay_index,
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

    install_tampering(
        nodes[relay_index],
        monkeypatch,
        E2EMessageType.DATA,
        "packet",
    )

    with pytest.raises(TunnelDataError):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            b"protected-message",
        )

    handlers[4].assert_not_awaited()

    assert destination_session.recv_counter == 0

    assert source_session.closed

    assert_relays_have_no_sessions(
        nodes,
        tunnel.tunnel_id,
    )


# 4. Повтор ранее принятого зашифрованного пакета.

async def test_e2e_replay_rejected(
    tunnel_nodes,
    monkeypatch,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    await establish_e2e(nodes, tunnel)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    packet_id = await nodes[0].send_e2e_data(
        tunnel.tunnel_id,
        b"original-message",
    )

    captured = next(
        payload["ciphertext"]
        for _, _, payload in transmissions
        if payload["packet_id"] == packet_id
    )

    with pytest.raises(TunnelDataError):

        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            captured,
        )

    handlers[4].assert_awaited_once()

    session = nodes[4].e2e_sessions.get_session(
        tunnel.tunnel_id
    )

    assert session.recv_counter == 1

    # После отклонения повтора корректное сообщение
    # с новым счётчиком должно приниматься.

    await nodes[0].send_e2e_data(
        tunnel.tunnel_id,
        b"next-valid-message",
    )

    assert handlers[4].await_count == 2

    assert session.recv_counter == 2


# 5–8. Подмена сообщений согласования ключей.

@pytest.mark.parametrize(
    "message_type, field",
    [
        (E2EMessageType.HELLO, "signature"),
        (E2EMessageType.RESPONSE, "signature"),
        (E2EMessageType.FINISH, "confirmation"),
        (E2EMessageType.READY, "confirmation"),
    ],
)
async def test_tampered_handshake_rejected(
    tunnel_nodes,
    monkeypatch,
    message_type,
    field,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    install_tampering(
        nodes[2],
        monkeypatch,
        message_type,
        field,
    )

    with pytest.raises(
        (E2EError, TunnelDataError)
    ):

        await nodes[0].establish_tunnel_e2e(
            tunnel.tunnel_id
        )

    assert not nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    for handler in handlers:
        handler.assert_not_awaited()

    assert_relays_have_no_sessions(
        nodes,
        tunnel.tunnel_id,
    )


# 9–10. Использование пакета другого туннеля.

@pytest.mark.parametrize(
    "replace_tunnel_id",
    [False, True],
)
async def test_cross_tunnel_ciphertext_rejected(
    tunnel_nodes,
    monkeypatch,
    replace_tunnel_id,
):
    nodes = tunnel_nodes

    first = await build_fixed_route(nodes)
    second = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    await establish_e2e(nodes, first)
    await establish_e2e(nodes, second)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    packet_id = await nodes[0].send_e2e_data(
        first.tunnel_id,
        b"first-tunnel-secret",
    )

    captured = next(
        payload["ciphertext"]
        for _, _, payload in transmissions
        if payload["packet_id"] == packet_id
    )

    if replace_tunnel_id:

        message_type, decoded = (
            decode_e2e_message(captured)
        )

        decoded["tunnel_id"] = second.tunnel_id

        captured = encode_e2e_message(
            message_type,
            decoded,
        )

    with pytest.raises(TunnelDataError):

        await nodes[0].send_tunnel_data(
            second.tunnel_id,
            captured,
        )

    handlers[4].assert_awaited_once()

    second_session = (
        nodes[4].e2e_sessions.get_session(
            second.tunnel_id
        )
    )

    assert second_session.recv_counter == 0

    # Проверяем, что второй туннель остаётся рабочим.

    await nodes[0].send_e2e_data(
        second.tunnel_id,
        b"second-tunnel-valid-message",
    )

    assert handlers[4].await_count == 2

    assert second_session.recv_counter == 1


# 11. Передача открытого текста вместо E2E-пакета.

async def test_plaintext_injection_rejected(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    await establish_e2e(nodes, tunnel)

    with pytest.raises(TunnelDataError):

        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            b"UNENCRYPTED_MESSAGE",
        )

    handlers[4].assert_not_awaited()


# 12. Зашифрованный пакет без согласования ключей.

async def test_ciphertext_without_session_rejected(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    fake_packet = encode_e2e_message(
        E2EMessageType.DATA,
        {
            "tunnel_id": tunnel.tunnel_id,
            "packet": b"\x00" * 64,
        },
    )

    with pytest.raises(TunnelDataError):

        await nodes[0].send_tunnel_data(
            tunnel.tunnel_id,
            fake_packet,
        )

    handlers[4].assert_not_awaited()

    assert not nodes[4].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )


# 13–15. Отключение ретранслятора до E2E-handshake.

@pytest.mark.parametrize(
    "relay_index",
    [1, 2, 3],
)
async def test_handshake_relay_failure_no_fallback(
    tunnel_nodes,
    monkeypatch,
    relay_index,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    await nodes[relay_index].stop()

    with pytest.raises(
        (E2EError, TunnelDataError)
    ):

        await nodes[0].establish_tunnel_e2e(
            tunnel.tunnel_id
        )

    assert not nodes[0].is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    expected = [
        (
            nodes[index].identity.node_id,
            nodes[index + 1].identity.node_id,
        )
        for index in range(relay_index)
    ]

    actual = [
        (sender, recipient)
        for sender, recipient, _ in transmissions
    ]

    assert actual == expected


# 16–18. Отключение ретранслятора после handshake.

@pytest.mark.parametrize(
    "relay_index",
    [1, 2, 3],
)
async def test_data_relay_failure_no_fallback(
    tunnel_nodes,
    monkeypatch,
    relay_index,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handlers = install_e2e_handlers(nodes)

    session = await establish_e2e(
        nodes,
        tunnel,
    )

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    await nodes[relay_index].stop()

    with pytest.raises(TunnelDataError):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            b"secret-after-relay-failure",
        )

    handlers[4].assert_not_awaited()

    assert session.closed

    expected = [
        (
            nodes[index].identity.node_id,
            nodes[index + 1].identity.node_id,
        )
        for index in range(relay_index)
    ]

    actual = [
        (sender, recipient)
        for sender, recipient, _ in transmissions
    ]

    assert actual == expected


# 19. Ретрансляторы не могут самостоятельно
# отправлять прикладные E2E-сообщения.

async def test_relay_cannot_send_e2e_data(
    tunnel_nodes,
    monkeypatch,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    await establish_e2e(nodes, tunnel)

    transmissions = trace_transmissions(
        nodes,
        monkeypatch,
    )

    for relay in nodes[1:-1]:

        with pytest.raises(E2EError):

            await relay.send_e2e_data(
                tunnel.tunnel_id,
                b"forged-message",
            )

    assert not transmissions


# 20. Получатель отклоняет прикладные данные.

async def test_application_rejection_closes_session(
    tunnel_nodes,
):
    nodes = tunnel_nodes

    tunnel = await build_fixed_route(nodes)

    handler = AsyncMock(return_value=False)

    nodes[4].set_e2e_delivery_handler(handler)

    source_session = await establish_e2e(
        nodes,
        tunnel,
    )

    destination_session = (
        nodes[4].e2e_sessions.get_session(
            tunnel.tunnel_id
        )
    )

    with pytest.raises(TunnelDataError):

        await nodes[0].send_e2e_data(
            tunnel.tunnel_id,
            b"rejected-application-message",
        )

    handler.assert_awaited_once()

    assert source_session.closed
    assert destination_session.closed