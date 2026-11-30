import secrets

import pytest

from p2p.node.node import Node

from p2p.identity.identity import (
    load_or_create_identity,
)

from p2p.identity.tls_identity import (
    ensure_tls_certificate,
)

from p2p.identity.tls_context import (
    create_client_identity_ssl_context,
    create_server_identity_ssl_context,
)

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

from test_node_tls import (
    get_free_port,
    make_config,
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message_type",
    [
        MessageType.TUNNEL_BUILD,
        MessageType.TUNNEL_COMMIT,
    ],
    ids=[
        "build_over_tls",
        "commit_over_tls",
    ],
)
async def test_tls_rejects_tunnel_requests(
    tmp_path,
    message_type,
    caplog,
):
    """
    Проверяет запрет построения и активации
    туннелей через взаимно аутентифицированный TLS.

    Даже доверенный TLS-участник обязан
    использовать AKE для работы с туннелями.
    """

    state1 = tmp_path / "tls_server"
    state2 = tmp_path / "tls_client"

    port1 = get_free_port()
    port2 = get_free_port()

    while port2 == port1:
        port2 = get_free_port()

    # Создаём постоянные идентичности.
    identity1 = load_or_create_identity(state1)
    identity2 = load_or_create_identity(state2)

    # Создаём TLS-сертификаты.
    cert1 = ensure_tls_certificate(
        identity1,
        state1,
    )

    cert2 = ensure_tls_certificate(
        identity2,
        state2,
    )

    # Настраиваем взаимное доверие.
    client_ssl1 = create_client_identity_ssl_context(
        identity1,
        cert1,
        [cert2],
    )

    server_ssl1 = create_server_identity_ssl_context(
        identity1,
        cert1,
        [cert2],
    )

    client_ssl2 = create_client_identity_ssl_context(
        identity2,
        cert2,
        [cert1],
    )

    server_ssl2 = create_server_identity_ssl_context(
        identity2,
        cert2,
        [cert1],
    )

    node1 = Node(
        make_config(state1, port1),
        tls_client_context=client_ssl1,
        tls_server_context=server_ssl1,
        allowed_node_ids={
            identity2.node_id,
        },
    )

    node2 = Node(
        make_config(state2, port2),
        tls_client_context=client_ssl2,
        tls_server_context=server_ssl2,
        allowed_node_ids={
            identity1.node_id,
        },
    )

    started_nodes = []

    try:
        await node1.start()
        started_nodes.append(node1)

        await node2.start()
        started_nodes.append(node2)

        # Убеждаемся, что AKE не используется.
        assert not node1.ake_enabled
        assert not node2.ake_enabled

        # Сначала проверяем работоспособность TLS.
        rtt = await node2.ping(
            host="127.0.0.1",
            port=port1,
            expected_node_id=identity1.node_id,
        )

        assert rtt >= 0

        # Формируем запрос построения
        # или активации туннеля.
        request_id = secrets.token_bytes(16)

        frame = Frame(
            version=1,
            message_type=message_type,
            flags=0,
            request_id=request_id,
            payload=encode_payload({}),
        )

        caplog.clear()

        # Отправляем запрос через настоящий TLS.
        with caplog.at_level("INFO"):
            response = await send_request(
                host="127.0.0.1",
                port=port1,
                frame=frame,
                connect_timeout=3.0,
                response_timeout=3.0,
                protocol_version=1,
                max_frame_payload=65536,
                ssl_context=client_ssl2,
                expected_node_id=identity1.node_id,
            )

        # Сервер должен вернуть явный отказ.
        assert response.message_type == MessageType.ERROR

        assert response.request_id == request_id

        assert response.flags == (
            FLAG_RESPONSE | FLAG_ERROR
        )

        error = decode_payload(response.payload)

        assert error["code"] == "AKE_REQUIRED"

        # Подтверждаем использование TLS.
        assert (
            "event=tls_peer_authenticated"
            in caplog.text
        )

        assert (
            "event=ake_peer_authenticated"
            not in caplog.text
        )

        # Запрос не должен создавать туннель.
        assert len(node1.tunnel_storage) == 0
        assert len(node2.tunnel_storage) == 0

        assert not node1.tunnel_storage.active_entries()
        assert not node2.tunnel_storage.active_entries()

        # Проверяем, что после отказа обычные
        # защищённые RPC продолжают работать.
        rtt = await node2.ping(
            host="127.0.0.1",
            port=port1,
            expected_node_id=identity1.node_id,
        )

        assert rtt >= 0

    finally:
        for node in reversed(started_nodes):
            await node.stop()