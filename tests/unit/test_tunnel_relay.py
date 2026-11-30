import asyncio

from dataclasses import replace

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.protocol.contact import Contact
from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.tunnel.models import (
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.commit_proof import (
    create_commit_request,
)

from p2p.tunnel.route_selector import SelectedRoute

from p2p.tunnel.storage import TunnelStorage

from p2p.tunnel.build_request import (
    BuildReplayGuard,
    create_build_request,
)

from p2p.tunnel.build_proof import (
    verify_confirmations,
)

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.relay import (
    TunnelRelay,
    TunnelRelayError,
)


@pytest.fixture
def network():
    identities = [
        NodeIdentity.from_private_key(
            Ed25519PrivateKey.generate()
        )
        for _ in range(5)
    ]

    contacts = tuple(
        Contact(
            node_id=identity.node_id,
            identity_algorithm="ed25519",
            identity_public_key=identity.public_key,
            host="127.0.0.1",
            port=9101 + index,
        )
        for index, identity in enumerate(identities)
    )

    route = TunnelRoute(
        source_node_id=contacts[0].node_id,
        relay_node_ids=tuple(
            contact.node_id
            for contact in contacts[1:-1]
        ),
        destination_node_id=contacts[-1].node_id,
    )

    selected = SelectedRoute(
        route=route,
        contacts=contacts,
    )

    storages = [
        TunnelStorage(identity.node_id)
        for identity in identities
    ]

    relays = {}

    calls = []

    unavailable = set()

    def make_sender(index):
        async def send(
            contact,
            message_type,
            payload,
        ):
            calls.append((
                identities[index].node_id,
                contact.node_id,
                message_type,
            ))

            if contact.node_id in unavailable:
                raise OSError(
                    "Node unavailable"
                )

            encoded = encode_tunnel_message(
                message_type,
                payload,
            )

            decoded = decode_tunnel_message(
                message_type,
                encoded,
            )

            relay = relays[contact.node_id]

            if message_type == MessageType.TUNNEL_BUILD:
                handler = relay.handle_build

            elif message_type == MessageType.TUNNEL_COMMIT:
                handler = relay.handle_commit

            else:
                raise AssertionError(
                    "Unexpected message type"
                )

            response_type, response = await handler(
                decoded,
                peer_node_id=identities[index].node_id,
            )

            encoded_response = (
                encode_tunnel_message(
                    response_type,
                    response,
                )
            )

            return (
                response_type,
                decode_tunnel_message(
                    response_type,
                    encoded_response,
                ),
            )

        return send

    for index in range(1, 5):
        identity = identities[index]

        relays[identity.node_id] = TunnelRelay(
            identity=identity,
            storage=storages[index],
            send=make_sender(index),
        )

    tunnel, payload = create_build_request(
        identities[0],
        selected,
    )

    return {
        "identities": identities,
        "contacts": contacts,
        "selected": selected,
        "storages": storages,
        "relays": relays,
        "calls": calls,
        "unavailable": unavailable,
        "tunnel": tunnel,
        "payload": payload,
    }


def get_relay(network, index):
    node_id = network["identities"][index].node_id

    return network["relays"][node_id]


async def start_build(network, payload=None):
    if payload is None:
        payload = network["payload"]

    return await get_relay(
        network,
        1,
    ).handle_build(
        payload,
        peer_node_id=network["identities"][0].node_id,
    )


@pytest.mark.asyncio
async def test_complete_build_chain(network):
    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_OK

    confirmed = verify_confirmations(
        response["confirmations"],
        network["tunnel"],
        network["selected"],
    )

    assert confirmed == tuple(
        identity.node_id
        for identity in network["identities"][1:]
    )


@pytest.mark.asyncio
async def test_build_uses_all_three_relays(network):
    await start_build(network)

    identities = network["identities"]

    expected = [
        (
            identities[index].node_id,
            identities[index + 1].node_id,
            MessageType.TUNNEL_BUILD,
        )
        for index in range(1, 4)
    ]

    assert network["calls"] == expected


@pytest.mark.asyncio
async def test_all_participants_registered(network):
    await start_build(network)

    tunnel_id = network["tunnel"].tunnel_id

    for storage in network["storages"][1:]:
        assert storage.contains(tunnel_id)


@pytest.mark.asyncio
async def test_all_participants_locally_ready(network):
    await start_build(network)

    tunnel_id = network["tunnel"].tunnel_id

    for index in range(1, 5):
        assert get_relay(
            network,
            index,
        ).is_ready(tunnel_id)


@pytest.mark.asyncio
async def test_no_premature_activation(network):
    await start_build(network)

    tunnel_id = network["tunnel"].tunnel_id

    for storage in network["storages"][1:]:
        entry = storage.require(tunnel_id)

        assert entry.state == TunnelState.BUILDING
        assert not entry.is_active


@pytest.mark.asyncio
async def test_destination_returns_own_signature(network):
    payload = dict(network["payload"])
    payload["hop_index"] = 4

    response_type, response = (
        await get_relay(
            network,
            4,
        ).handle_build(
            payload,
            peer_node_id=network["identities"][3].node_id,
        )
    )

    assert response_type == MessageType.TUNNEL_BUILD_OK

    assert len(response["confirmations"]) == 1

    assert response["confirmations"][0]["hop_index"] == 4

    assert network["calls"] == []


@pytest.mark.asyncio
async def test_reject_wrong_previous_hop(network):
    response_type, response = (
        await get_relay(
            network,
            1,
        ).handle_build(
            network["payload"],
            peer_node_id=network["identities"][2].node_id,
        )
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_BUILD"

    assert len(network["storages"][1]) == 0
    assert network["calls"] == []


@pytest.mark.asyncio
async def test_reject_modified_source_signature(network):
    payload = dict(network["payload"])
    payload["source_signature"] = b"x" * 64

    response_type, response = await start_build(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_BUILD"

    assert network["calls"] == []


@pytest.mark.asyncio
async def test_reject_modified_route(network):
    payload = dict(network["payload"])

    contacts = list(payload["route"])

    contacts[2] = replace(
        contacts[2],
        port=9999,
    )

    payload["route"] = contacts

    response_type, _ = await start_build(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert network["calls"] == []


@pytest.mark.asyncio
async def test_reject_duplicate_build(network):
    first_type, _ = await start_build(network)

    assert first_type == MessageType.TUNNEL_BUILD_OK

    calls_before = len(network["calls"])

    second_type, response = await start_build(
        network
    )

    assert second_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "BUILD_REJECTED"

    assert len(network["calls"]) == calls_before

    assert get_relay(
        network,
        1,
    ).is_ready(
        network["tunnel"].tunnel_id
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failed_index",
    [2, 3, 4],
)
async def test_unavailable_participant(
    network,
    failed_index,
):
    failed_node_id = (
        network["identities"][failed_index].node_id
    )

    network["unavailable"].add(
        failed_node_id
    )

    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL

    assert response["code"] == "RELAY_UNAVAILABLE"

    assert response["failed_node_id"] == failed_node_id

    for storage in network["storages"][1:]:
        assert len(storage) == 0


@pytest.mark.asyncio
async def test_build_timeout(network):
    relay = get_relay(network, 1)

    async def slow_send(*args):
        await asyncio.sleep(10)

    relay.send = slow_send
    relay.build_timeout = 0.01

    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "BUILD_TIMEOUT"

    assert len(network["storages"][1]) == 0


@pytest.mark.asyncio
async def test_reject_wrong_response_tunnel_id(network):
    relay = get_relay(network, 1)

    async def invalid_send(*args):
        return (
            MessageType.TUNNEL_BUILD_FAIL,
            {
                "tunnel_id": b"X" * 16,
                "failed_node_id": (
                    network["identities"][2].node_id
                ),
                "code": "TEST_FAILURE",
                "reason": "Test failure",
            },
        )

    relay.send = invalid_send

    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL

    assert response["code"] == "INVALID_BUILD_RESPONSE"

    assert len(network["storages"][1]) == 0


@pytest.mark.asyncio
async def test_reject_unexpected_response_type(network):
    relay = get_relay(network, 1)

    async def invalid_send(*args):
        return MessageType.PONG, {}

    relay.send = invalid_send

    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL

    assert response["code"] == "INVALID_BUILD_RESPONSE"


@pytest.mark.asyncio
async def test_reject_forged_confirmations(network):
    relay = get_relay(network, 1)

    async def forged_send(*args):
        return (
            MessageType.TUNNEL_BUILD_OK,
            {
                "tunnel_id": network["tunnel"].tunnel_id,
                "confirmations": [
                    {
                        "node_id": identity.node_id,
                        "hop_index": index,
                        "signature": b"x" * 64,
                    }
                    for index, identity in enumerate(
                        network["identities"][2:],
                        start=2,
                    )
                ],
            },
        )

    relay.send = forged_send

    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL

    assert response["code"] == "INVALID_BUILD_RESPONSE"

    assert len(network["storages"][1]) == 0


@pytest.mark.asyncio
async def test_reject_incomplete_confirmations(network):
    relay = get_relay(network, 1)

    async def incomplete_send(*args):
        return (
            MessageType.TUNNEL_BUILD_OK,
            {
                "tunnel_id": network["tunnel"].tunnel_id,
                "confirmations": [
                    {
                        "node_id": (
                            network["identities"][2].node_id
                        ),
                        "hop_index": 2,
                        "signature": b"x" * 64,
                    },
                ],
            },
        )

    relay.send = incomplete_send

    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL

    assert response["code"] == "INVALID_BUILD_RESPONSE"


@pytest.mark.asyncio
async def test_cancelled_build_cleans_local_storage(network):
    relay = get_relay(network, 1)

    started = asyncio.Event()

    async def slow_send(*args):
        started.set()

        await asyncio.sleep(10)

    relay.send = slow_send

    task = asyncio.create_task(
        start_build(network)
    )

    await asyncio.wait_for(
        started.wait(),
        timeout=1,
    )

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert len(network["storages"][1]) == 0


@pytest.mark.asyncio
async def test_ready_request_is_available(network):
    await start_build(network)

    tunnel_id = network["tunnel"].tunnel_id

    request = get_relay(
        network,
        2,
    ).get_ready_request(tunnel_id)

    assert request is not None
    assert request.hop_index == 2

    assert request.tunnel.tunnel_id == tunnel_id


@pytest.mark.asyncio
async def test_unknown_tunnel_is_not_ready(network):
    relay = get_relay(network, 1)

    assert not relay.is_ready(b"X" * 16)

    assert relay.get_ready_request(
        b"X" * 16
    ) is None


@pytest.mark.asyncio
async def test_cleanup_ready_after_local_close(network):
    await start_build(network)

    tunnel_id = network["tunnel"].tunnel_id

    relay = get_relay(network, 1)

    entry = relay.storage.require(tunnel_id)

    entry.state_machine.fail_build(
        "test_cleanup"
    )

    relay.storage.remove(tunnel_id)

    assert relay.cleanup_ready() == 1

    assert not relay.is_ready(tunnel_id)


@pytest.mark.asyncio
async def test_invalid_tunnel_id(network):
    payload = dict(network["payload"])
    payload["tunnel_id"] = b"invalid"

    with pytest.raises(PayloadError):
        await start_build(
            network,
            payload,
        )


@pytest.mark.asyncio
async def test_build_logging(network, caplog):
    with caplog.at_level("INFO"):
        await start_build(network)

    assert "event=tunnel_build_received" in caplog.text
    assert "event=tunnel_build_forwarded" in caplog.text
    assert "event=tunnel_local_ready" in caplog.text


def test_storage_identity_mismatch(network):
    with pytest.raises(TunnelRelayError):
        TunnelRelay(
            identity=network["identities"][1],
            storage=network["storages"][2],
            send=lambda *args: None,
        )


def test_external_replay_guard_is_preserved(network):
    guard = BuildReplayGuard()

    relay = TunnelRelay(
        identity=network["identities"][1],
        storage=network["storages"][1],
        send=lambda *args: None,
        replay_guard=guard,
    )

    assert relay.replay_guard is guard


@pytest.mark.parametrize(
    "timeout",
    [0, -1, True, float("inf"), float("nan")],
)
def test_invalid_build_timeout(network, timeout):
    with pytest.raises(TunnelRelayError):
        TunnelRelay(
            identity=network["identities"][1],
            storage=network["storages"][1],
            send=lambda *args: None,
            build_timeout=timeout,
        )


# ==================================================
# Тесты согласованной активации туннеля
# ==================================================


async def prepare_commit(network):
    response_type, response = await start_build(
        network
    )

    assert response_type == MessageType.TUNNEL_BUILD_OK

    return create_commit_request(
        network["identities"][0],
        network["tunnel"],
        network["selected"],
        response["confirmations"],
    )


async def start_commit(network, payload):
    return await get_relay(
        network,
        1,
    ).handle_commit(
        payload,
        peer_node_id=network["identities"][0].node_id,
    )


@pytest.mark.asyncio
async def test_complete_commit_activation(network):
    payload = await prepare_commit(network)

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_COMMIT_OK

    assert response["tunnel_id"] == (
        network["tunnel"].tunnel_id
    )

    for storage in network["storages"][1:]:
        entry = storage.require(
            network["tunnel"].tunnel_id
        )

        assert entry.state == TunnelState.ACTIVE
        assert entry.is_active


@pytest.mark.asyncio
async def test_commit_uses_all_three_relays(network):
    payload = await prepare_commit(network)

    network["calls"].clear()

    await start_commit(network, payload)

    identities = network["identities"]

    expected = [
        (
            identities[index].node_id,
            identities[index + 1].node_id,
            MessageType.TUNNEL_COMMIT,
        )
        for index in range(1, 4)
    ]

    assert network["calls"] == expected


@pytest.mark.asyncio
async def test_commit_confirms_all_participants(network):
    payload = await prepare_commit(network)

    await start_commit(network, payload)

    expected = frozenset(
        identity.node_id
        for identity in network["identities"][1:]
    )

    for storage in network["storages"][1:]:
        machine = storage.require(
            network["tunnel"].tunnel_id
        ).state_machine

        assert machine.confirmed_nodes == expected

        assert not machine.pending_confirmations


@pytest.mark.asyncio
async def test_commit_without_build(network):
    response_type, response = await start_commit(
        network,
        {
            "tunnel_id": network["tunnel"].tunnel_id,
        },
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "TUNNEL_NOT_READY"

    assert network["calls"] == []


@pytest.mark.asyncio
async def test_commit_unknown_tunnel(network):
    payload = await prepare_commit(network)

    payload["tunnel_id"] = b"x" * 16

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "TUNNEL_NOT_READY"


@pytest.mark.asyncio
async def test_commit_invalid_tunnel_id(network):
    with pytest.raises(PayloadError):
        await start_commit(
            network,
            {"tunnel_id": b"invalid"},
        )


@pytest.mark.asyncio
async def test_commit_rejects_forged_signature(network):
    payload = await prepare_commit(network)

    payload["source_signature"] = b"x" * 64

    network["calls"].clear()

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT"

    assert network["calls"] == []

    for storage in network["storages"][1:]:
        entry = storage.require(
            network["tunnel"].tunnel_id
        )

        assert entry.state == TunnelState.BUILDING


@pytest.mark.asyncio
async def test_commit_rejects_forged_confirmation(network):
    payload = await prepare_commit(network)

    payload["confirmations"][2]["signature"] = (
        b"x" * 64
    )

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT"


@pytest.mark.asyncio
async def test_commit_rejects_incomplete_chain(network):
    payload = await prepare_commit(network)

    payload["confirmations"].pop()

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT"


@pytest.mark.asyncio
async def test_commit_rejects_wrong_previous_hop(network):
    payload = await prepare_commit(network)

    response_type, response = (
        await get_relay(
            network,
            1,
        ).handle_commit(
            payload,
            peer_node_id=network["identities"][3].node_id,
        )
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT"


@pytest.mark.asyncio
async def test_commit_rejects_wrong_hop_index(network):
    payload = await prepare_commit(network)

    payload["hop_index"] = 2

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT"


@pytest.mark.asyncio
async def test_duplicate_commit_is_idempotent(network):
    payload = await prepare_commit(network)

    first_type, first_response = await start_commit(
        network,
        payload,
    )

    assert first_type == MessageType.TUNNEL_COMMIT_OK

    network["calls"].clear()

    entry = network["storages"][1].require(
        network["tunnel"].tunnel_id
    )

    history_before = entry.state_machine.history

    second_type, second_response = await start_commit(
        network,
        payload,
    )

    assert second_type == first_type
    assert second_response == first_response

    assert network["calls"] == []

    assert (
        entry.state_machine.history
        == history_before
    )


@pytest.mark.asyncio
async def test_invalid_commit_preserves_active_tunnel(network):
    payload = await prepare_commit(network)

    await start_commit(network, payload)

    payload["source_signature"] = b"x" * 64

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT"

    for storage in network["storages"][1:]:
        entry = storage.require(
            network["tunnel"].tunnel_id
        )

        assert entry.is_active


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failed_index",
    [2, 3, 4],
)
async def test_commit_unavailable_participant(
    network,
    failed_index,
):
    payload = await prepare_commit(network)

    failed_node_id = (
        network["identities"][failed_index].node_id
    )

    network["unavailable"].add(
        failed_node_id
    )

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL

    assert response["code"] == "RELAY_UNAVAILABLE"

    assert response["failed_node_id"] == failed_node_id

    # Участники до точки отказа очищены.
    for index in range(1, failed_index):
        assert len(network["storages"][index]) == 0

    # Недоступные и последующие участники
    # пока не были активированы.
    for index in range(failed_index, 5):
        entry = network["storages"][index].require(
            network["tunnel"].tunnel_id
        )

        assert entry.state == TunnelState.BUILDING


@pytest.mark.asyncio
async def test_commit_timeout(network):
    payload = await prepare_commit(network)

    relay = get_relay(network, 1)

    async def slow_send(*args):
        await asyncio.sleep(10)

    relay.send = slow_send
    relay.build_timeout = 0.01

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "COMMIT_TIMEOUT"

    assert len(relay.storage) == 0

    assert not relay._committing


@pytest.mark.asyncio
async def test_commit_wrong_response_tunnel_id(network):
    payload = await prepare_commit(network)

    relay = get_relay(network, 1)

    async def invalid_send(*args):
        return (
            MessageType.TUNNEL_COMMIT_OK,
            {"tunnel_id": b"x" * 16},
        )

    relay.send = invalid_send

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT_RESPONSE"

    assert len(relay.storage) == 0


@pytest.mark.asyncio
async def test_commit_unexpected_response_type(network):
    payload = await prepare_commit(network)

    relay = get_relay(network, 1)

    async def invalid_send(*args):
        return MessageType.PONG, {}

    relay.send = invalid_send

    response_type, response = await start_commit(
        network,
        payload,
    )

    assert response_type == MessageType.TUNNEL_BUILD_FAIL
    assert response["code"] == "INVALID_COMMIT_RESPONSE"


@pytest.mark.asyncio
async def test_commit_cancellation(network):
    payload = await prepare_commit(network)

    relay = get_relay(network, 1)

    started = asyncio.Event()

    async def slow_send(*args):
        started.set()

        await asyncio.sleep(10)

    relay.send = slow_send

    task = asyncio.create_task(
        start_commit(network, payload)
    )

    await asyncio.wait_for(
        started.wait(),
        timeout=1,
    )

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert len(relay.storage) == 0

    assert not relay._committing


@pytest.mark.asyncio
async def test_concurrent_commit_is_rejected(network):
    payload = await prepare_commit(network)

    relay = get_relay(network, 1)

    original_send = relay.send

    started = asyncio.Event()
    release = asyncio.Event()

    async def delayed_send(*args):
        started.set()

        await release.wait()

        return await original_send(*args)

    relay.send = delayed_send

    task = asyncio.create_task(
        start_commit(network, payload)
    )

    try:
        await asyncio.wait_for(
            started.wait(),
            timeout=1,
        )

        response_type, response = await start_commit(
            network,
            payload,
        )

        assert (
            response_type
            == MessageType.TUNNEL_BUILD_FAIL
        )

        assert response["code"] == "COMMIT_IN_PROGRESS"

        entry = relay.storage.require(
            network["tunnel"].tunnel_id
        )

        assert entry.state == TunnelState.BUILDING

        release.set()

        first_type, _ = await task

        assert first_type == MessageType.TUNNEL_COMMIT_OK

        assert entry.is_active

        assert not relay._committing

    finally:
        if not task.done():
            task.cancel()

            with pytest.raises(asyncio.CancelledError):
                await task


@pytest.mark.asyncio
async def test_commit_activation_order(network):
    payload = await prepare_commit(network)

    activation_order = []

    for index in range(1, 5):
        relay = get_relay(network, index)

        original_handler = relay.handle_commit

        def wrap_handler(handler, node_index):
            async def wrapped(*args, **kwargs):
                response_type, response = await handler(
                    *args,
                    **kwargs,
                )

                if (
                    response_type
                    == MessageType.TUNNEL_COMMIT_OK
                ):
                    activation_order.append(node_index)

                return response_type, response

            return wrapped

        relay.handle_commit = wrap_handler(
            original_handler,
            index,
        )

    await start_commit(network, payload)

    assert activation_order == [4, 3, 2, 1]


@pytest.mark.asyncio
async def test_commit_logging(network, caplog):
    payload = await prepare_commit(network)

    with caplog.at_level("INFO"):
        await start_commit(network, payload)

    assert "event=tunnel_commit_received" in caplog.text

    assert "event=tunnel_commit_forwarded" in caplog.text

    assert "event=tunnel_activated" in caplog.text

