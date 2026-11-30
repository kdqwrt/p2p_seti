import secrets
from copy import deepcopy

import pytest

from p2p.node.node import Node

from p2p.protocol.constants import (
    MessageType,
    FLAG_RESPONSE,
    FLAG_ERROR,
)

from p2p.protocol.frame import Frame
from p2p.protocol.payload_codec import (
    encode_payload,
    decode_payload,
)

from p2p.transport.connection import send_request

from p2p.tunnel.models import TunnelState

from p2p.tunnel.build_request import (
    create_build_request,
)

from p2p.tunnel.commit_proof import (
    create_commit_request,
)

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.manager import TunnelBuildError

from test_tunnel_build_ake import (
    tunnel_nodes,
    make_selected_route,
    make_config,
    get_free_ports,
    assert_all_active,
)


# ============================================================
# Вспомогательные функции
# ============================================================


def make_build(nodes):
    selected = make_selected_route(nodes)

    tunnel, payload = create_build_request(
        nodes[0].identity,
        selected,
        ttl_seconds=300,
    )

    return tunnel, selected, payload


def corrupt_signature(signature):
    return bytes([signature[0] ^ 1]) + signature[1:]


def assert_no_active_tunnels(nodes):
    for node in nodes:
        assert not node.tunnel_storage.active_entries()


def assert_empty_storage(nodes):
    for node in nodes:
        assert len(node.tunnel_storage) == 0


def assert_failure(
    response_type,
    response,
    tunnel_id,
    expected_code,
):
    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["tunnel_id"] == tunnel_id
    assert response["code"] == expected_code


async def exchange(
    sender,
    receiver,
    message_type,
    payload,
    *,
    request_id=None,
    use_ake=True,
    raw_payload=False,
):
    if request_id is None:
        request_id = secrets.token_bytes(16)

    if raw_payload:
        encoded = payload
    else:
        encoded = encode_tunnel_message(
            message_type,
            payload,
        )

    frame = Frame(
        version=1,
        message_type=message_type,
        flags=0,
        request_id=request_id,
        payload=encoded,
    )

    security = {}

    if use_ake:
        security = {
            "expected_node_id": receiver.identity.node_id,
            "ake_identity": sender.identity,
            "ake_options": sender.ake_options,
        }

    response = await send_request(
        host=receiver.local_contact.host,
        port=receiver.local_contact.port,
        frame=frame,
        connect_timeout=2.0,
        response_timeout=15.0,
        protocol_version=1,
        max_frame_payload=65536,
        **security,
    )

    assert response.request_id == request_id
    assert response.flags & FLAG_RESPONSE

    if response.message_type == MessageType.ERROR:
        assert response.flags & FLAG_ERROR

        return (
            response.message_type,
            decode_payload(response.payload),
        )

    return (
        response.message_type,
        decode_tunnel_message(
            response.message_type,
            response.payload,
        ),
    )


async def prepare_build(nodes):
    tunnel, selected, payload = make_build(nodes)

    response_type, response = await exchange(
        nodes[0],
        nodes[1],
        MessageType.TUNNEL_BUILD,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_OK
    assert response["tunnel_id"] == tunnel.tunnel_id

    confirmations = response["confirmations"]

    assert len(confirmations) == 4

    for node in nodes[1:]:
        entry = node.tunnel_storage.require(
            tunnel.tunnel_id
        )

        assert entry.state == TunnelState.BUILDING

        assert node.tunnel_relay.is_ready(
            tunnel.tunnel_id
        )

    assert_no_active_tunnels(nodes)

    return tunnel, selected, payload, confirmations


def make_commit(
    nodes,
    tunnel,
    selected,
    confirmations,
):
    return create_commit_request(
        nodes[0].identity,
        tunnel,
        selected,
        confirmations,
    )


# ============================================================
# 1–2. Запрет BUILD и COMMIT без AKE
# ============================================================


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message_type",
    [
        MessageType.TUNNEL_BUILD,
        MessageType.TUNNEL_COMMIT,
    ],
)
async def test_plain_tcp_rejects_tunnel_requests(
    tmp_path,
    message_type,
):
    port = get_free_ports(1)[0]

    node = Node(
        make_config(
            tmp_path,
            "negative_plain_tcp",
            port,
            transport_mode="tcp",
        )
    )

    try:
        await node.start()

        response_type, response = await exchange(
            None,
            node,
            message_type,
            encode_payload({}),
            use_ake=False,
            raw_payload=True,
        )

        assert response_type == MessageType.ERROR
        assert response["code"] == "AKE_REQUIRED"

        assert len(node.tunnel_storage) == 0

    finally:
        await node.stop()


# ============================================================
# 3. BUILD от неправильного предыдущего участника
# ============================================================


@pytest.mark.asyncio
async def test_build_rejects_wrong_authenticated_peer(
    tunnel_nodes,
):
    tunnel, _, payload = make_build(tunnel_nodes)

    # Узел 3 пытается отправить запрос узлу 2,
    # хотя предыдущим участником должен быть узел 1.

    response_type, response = await exchange(
        tunnel_nodes[2],
        tunnel_nodes[1],
        MessageType.TUNNEL_BUILD,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_BUILD",
    )

    assert_empty_storage(tunnel_nodes)


# ============================================================
# 4. Подмена подписи инициатора
# ============================================================


@pytest.mark.asyncio
async def test_build_rejects_modified_source_signature(
    tunnel_nodes,
):
    tunnel, _, payload = make_build(tunnel_nodes)

    payload["source_signature"] = corrupt_signature(
        payload["source_signature"]
    )

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_BUILD,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_BUILD",
    )

    assert_empty_storage(tunnel_nodes)


# ============================================================
# 5. Подмена подписанного TTL
# ============================================================


@pytest.mark.asyncio
async def test_build_rejects_modified_ttl(
    tunnel_nodes,
):
    tunnel, _, payload = make_build(tunnel_nodes)

    payload["ttl_seconds"] -= 1

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_BUILD,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_BUILD",
    )

    assert_empty_storage(tunnel_nodes)


# ============================================================
# 6. Попытка пропустить ретранслятор
# ============================================================


@pytest.mark.asyncio
async def test_build_rejects_skipped_relay(
    tunnel_nodes,
):
    tunnel, _, payload = make_build(tunnel_nodes)

    payload["hop_index"] = 2

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[2],
        MessageType.TUNNEL_BUILD,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_BUILD",
    )

    assert_empty_storage(tunnel_nodes)


# ============================================================
# 7. Повтор BUILD с новым RPC request_id
# ============================================================


@pytest.mark.asyncio
async def test_build_replay_with_new_rpc_id(
    tunnel_nodes,
):
    tunnel, _, payload, _ = await prepare_build(
        tunnel_nodes
    )

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_BUILD,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "BUILD_REJECTED",
    )

    for node in tunnel_nodes[1:]:
        assert len(node.tunnel_storage) == 1

        entry = node.tunnel_storage.require(
            tunnel.tunnel_id
        )

        assert entry.state == TunnelState.BUILDING

    assert_no_active_tunnels(tunnel_nodes)


# ============================================================
# 8. Повтор RPC в новой AKE-сессии
# ============================================================


@pytest.mark.asyncio
async def test_build_rpc_replay_across_ake_sessions(
    tunnel_nodes,
):
    tunnel, _, payload = make_build(tunnel_nodes)

    request_id = secrets.token_bytes(16)

    first_type, first_response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_BUILD,
        payload,
        request_id=request_id,
    )

    assert first_type == MessageType.TUNNEL_BUILD_OK
    assert first_response["tunnel_id"] == tunnel.tunnel_id

    second_type, second_response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_BUILD,
        payload,
        request_id=request_id,
    )

    assert second_type == MessageType.ERROR

    assert second_response["code"] == "REPLAY_DETECTED"

    assert_no_active_tunnels(tunnel_nodes)

    for node in tunnel_nodes[1:]:
        assert len(node.tunnel_storage) == 1


# ============================================================
# 9. COMMIT до выполнения BUILD
# ============================================================


@pytest.mark.asyncio
async def test_commit_without_build(
    tunnel_nodes,
):
    tunnel, _, _ = make_build(tunnel_nodes)

    # Структурно корректный COMMIT,
    # но локальный BUILD ещё не выполнялся.

    confirmations = [
        {
            "node_id": node.identity.node_id,
            "hop_index": index,
            "signature": b"x" * 64,
        }
        for index, node in enumerate(
            tunnel_nodes[1:],
            start=1,
        )
    ]

    payload = {
        "tunnel_id": tunnel.tunnel_id,
        "hop_index": 1,
        "confirmations": confirmations,
        "source_signature": b"x" * 64,
    }

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "TUNNEL_NOT_READY",
    )

    assert_empty_storage(tunnel_nodes)


# ============================================================
# 10. COMMIT от неправильного участника
# ============================================================


@pytest.mark.asyncio
async def test_commit_rejects_wrong_authenticated_peer(
    tunnel_nodes,
):
    tunnel, selected, _, confirmations = (
        await prepare_build(tunnel_nodes)
    )

    payload = make_commit(
        tunnel_nodes,
        tunnel,
        selected,
        confirmations,
    )

    response_type, response = await exchange(
        tunnel_nodes[2],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_COMMIT",
    )

    assert_no_active_tunnels(tunnel_nodes)


# ============================================================
# 11. Подмена подписи COMMIT
# ============================================================


@pytest.mark.asyncio
async def test_commit_rejects_modified_source_signature(
    tunnel_nodes,
):
    tunnel, selected, _, confirmations = (
        await prepare_build(tunnel_nodes)
    )

    payload = make_commit(
        tunnel_nodes,
        tunnel,
        selected,
        confirmations,
    )

    payload["source_signature"] = corrupt_signature(
        payload["source_signature"]
    )

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_COMMIT",
    )

    assert_no_active_tunnels(tunnel_nodes)


# ============================================================
# 12–15. Подмена подтверждения каждого участника
# ============================================================


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "confirmation_index",
    [0, 1, 2, 3],
)
async def test_commit_rejects_modified_confirmation(
    tunnel_nodes,
    confirmation_index,
):
    tunnel, selected, _, confirmations = (
        await prepare_build(tunnel_nodes)
    )

    payload = make_commit(
        tunnel_nodes,
        tunnel,
        selected,
        confirmations,
    )

    payload = deepcopy(payload)

    confirmation = payload["confirmations"][
        confirmation_index
    ]

    confirmation["signature"] = corrupt_signature(
        confirmation["signature"]
    )

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_COMMIT",
    )

    assert_no_active_tunnels(tunnel_nodes)


# ============================================================
# 16. COMMIT без полного набора подтверждений
# ============================================================


@pytest.mark.asyncio
async def test_commit_rejects_incomplete_confirmations(
    tunnel_nodes,
):
    tunnel, selected, _, confirmations = (
        await prepare_build(tunnel_nodes)
    )

    payload = make_commit(
        tunnel_nodes,
        tunnel,
        selected,
        confirmations,
    )

    payload["confirmations"] = (
        payload["confirmations"][:-1]
    )

    # Обходим локальную проверку кодировщика,
    # чтобы некорректный запрос дошёл до сервера.

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        encode_payload(payload),
        raw_payload=True,
    )

    assert response_type == MessageType.ERROR

    assert response["code"] == "INVALID_PAYLOAD"

    assert_no_active_tunnels(tunnel_nodes)


# ============================================================
# 17–18. Некорректный формат BUILD и COMMIT
# ============================================================


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message_type",
    [
        MessageType.TUNNEL_BUILD,
        MessageType.TUNNEL_COMMIT,
    ],
)
async def test_tunnel_rejects_malformed_payload(
    tunnel_nodes,
    message_type,
):
    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        message_type,
        encode_payload({}),
        raw_payload=True,
    )

    assert response_type == MessageType.ERROR
    assert response["code"] == "INVALID_PAYLOAD"

    assert_empty_storage(tunnel_nodes)


# ============================================================
# 19. Подмена подтверждения в ответе ретранслятора
# ============================================================


@pytest.mark.asyncio
async def test_source_rejects_forged_build_response(
    tunnel_nodes,
    monkeypatch,
):
    source = tunnel_nodes[0]
    selected = make_selected_route(tunnel_nodes)

    original_send = source.tunnel_manager.send

    async def modified_send(
        contact,
        message_type,
        payload,
    ):
        response_type, response = await original_send(
            contact,
            message_type,
            payload,
        )

        if response_type == MessageType.TUNNEL_BUILD_OK:
            response = deepcopy(response)

            confirmation = response["confirmations"][-1]

            confirmation["signature"] = corrupt_signature(
                confirmation["signature"]
            )

        return response_type, response

    monkeypatch.setattr(
        source.tunnel_manager,
        "send",
        modified_send,
    )

    with pytest.raises(TunnelBuildError) as exc:
        await source.tunnel_manager.build_selected_route(
            selected
        )

    assert exc.value.code == "VALIDATION_FAILED"

    assert len(source.tunnel_storage) == 0

    assert_no_active_tunnels(tunnel_nodes)


# ============================================================
# 20. Некорректный COMMIT не уничтожает готовый туннель
# ============================================================


@pytest.mark.asyncio
async def test_invalid_commit_preserves_ready_tunnel(
    tunnel_nodes,
):
    tunnel, selected, _, confirmations = (
        await prepare_build(tunnel_nodes)
    )

    valid_payload = make_commit(
        tunnel_nodes,
        tunnel,
        selected,
        confirmations,
    )

    invalid_payload = deepcopy(valid_payload)

    invalid_payload["source_signature"] = corrupt_signature(
        invalid_payload["source_signature"]
    )

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        invalid_payload,
    )

    assert_failure(
        response_type,
        response,
        tunnel.tunnel_id,
        "INVALID_COMMIT",
    )

    assert_no_active_tunnels(tunnel_nodes)

    for node in tunnel_nodes[1:]:
        assert node.tunnel_relay.is_ready(
            tunnel.tunnel_id
        )

    # После отклонения подменённого запроса
    # корректный COMMIT должен успешно выполниться.

    response_type, response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        valid_payload,
    )

    assert response_type == MessageType.TUNNEL_COMMIT_OK

    assert response["tunnel_id"] == tunnel.tunnel_id

    for node in tunnel_nodes[1:]:
        entry = node.tunnel_storage.require(
            tunnel.tunnel_id
        )

        assert entry.is_active

        assert not entry.state_machine.pending_confirmations


# ============================================================
# 21. Повтор корректного COMMIT безопасен
# ============================================================


@pytest.mark.asyncio
async def test_duplicate_valid_commit_is_idempotent(
    tunnel_nodes,
):
    tunnel, selected, _, confirmations = (
        await prepare_build(tunnel_nodes)
    )

    payload = make_commit(
        tunnel_nodes,
        tunnel,
        selected,
        confirmations,
    )

    first_type, first_response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        payload,
    )

    assert first_type == MessageType.TUNNEL_COMMIT_OK

    assert first_response["tunnel_id"] == tunnel.tunnel_id

    history_sizes = {
        node.identity.node_id: len(
            node.tunnel_storage.require(
                tunnel.tunnel_id
            ).state_machine.history
        )
        for node in tunnel_nodes[1:]
    }

    second_type, second_response = await exchange(
        tunnel_nodes[0],
        tunnel_nodes[1],
        MessageType.TUNNEL_COMMIT,
        payload,
    )

    assert second_type == MessageType.TUNNEL_COMMIT_OK

    assert second_response["tunnel_id"] == tunnel.tunnel_id

    for node in tunnel_nodes[1:]:
        entry = node.tunnel_storage.require(
            tunnel.tunnel_id
        )

        assert entry.is_active

        assert len(node.tunnel_storage) == 1

        assert len(entry.state_machine.history) == (
            history_sizes[node.identity.node_id]
        )