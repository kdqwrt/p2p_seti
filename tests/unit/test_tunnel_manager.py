import asyncio

from dataclasses import replace

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.protocol.contact import Contact
from p2p.protocol.constants import MessageType

from p2p.tunnel.models import (
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.route_selector import (
    SelectedRoute,
    RouteSelectionError,
)

from p2p.tunnel.storage import TunnelStorage

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.relay import TunnelRelay

from p2p.tunnel.manager import (
    TunnelManager,
    TunnelManagerError,
    TunnelBuildError,
)


class FakeRouteSelector:
    """Имитирует результат поиска маршрута через DHT."""

    def __init__(self, selected):
        self.selected = selected
        self.calls = []

    async def select_route(
        self,
        destination_node_id,
        *,
        excluded_node_ids=None,
    ):
        self.calls.append((
            destination_node_id,
            excluded_node_ids,
        ))

        if (
            destination_node_id
            != self.selected.destination.node_id
        ):
            raise RouteSelectionError(
                "Destination not found"
            )

        return self.selected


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
                raise OSError("Node unavailable")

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

            encoded_response = encode_tunnel_message(
                response_type,
                response,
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

    selector = FakeRouteSelector(selected)

    manager = TunnelManager(
        identity=identities[0],
        storage=storages[0],
        route_selector=selector,
        send=make_sender(0),
    )

    return {
        "identities": identities,
        "contacts": contacts,
        "selected": selected,
        "storages": storages,
        "relays": relays,
        "calls": calls,
        "unavailable": unavailable,
        "selector": selector,
        "manager": manager,
        "destination": identities[4].node_id,
    }


async def build(network):
    return await network["manager"].build_tunnel(
        network["destination"]
    )


@pytest.mark.asyncio
async def test_manager_builds_active_tunnel(network):
    tunnel = await build(network)

    assert tunnel.state == TunnelState.ACTIVE
    assert tunnel.route.relay_count == 3
    assert tunnel.route.hop_count == 4


@pytest.mark.asyncio
async def test_all_five_nodes_are_active(network):
    tunnel = await build(network)

    for storage in network["storages"]:
        entry = storage.require(tunnel.tunnel_id)

        assert entry.state == TunnelState.ACTIVE
        assert entry.is_active


@pytest.mark.asyncio
async def test_manager_uses_route_selector(network):
    await build(network)

    assert network["selector"].calls == [
        (network["destination"], None)
    ]


@pytest.mark.asyncio
async def test_manager_passes_excluded_nodes(network):
    excluded = {b"x" * 32}

    await network["manager"].build_tunnel(
        network["destination"],
        excluded_node_ids=excluded,
    )

    assert network["selector"].calls == [
        (network["destination"], excluded)
    ]


@pytest.mark.asyncio
async def test_manager_uses_complete_route(network):
    await build(network)

    identities = network["identities"]

    expected = []

    for message_type in (
        MessageType.TUNNEL_BUILD,
        MessageType.TUNNEL_COMMIT,
    ):
        for index in range(4):
            expected.append((
                identities[index].node_id,
                identities[index + 1].node_id,
                message_type,
            ))

    assert network["calls"] == expected


@pytest.mark.asyncio
async def test_source_activates_last(network):
    manager = network["manager"]

    original_send = manager.send

    async def checked_send(
        contact,
        message_type,
        payload,
    ):
        entry = manager.storage.require(
            payload["tunnel_id"]
        )

        assert entry.state == TunnelState.BUILDING

        response = await original_send(
            contact,
            message_type,
            payload,
        )

        assert entry.state == TunnelState.BUILDING

        if message_type == MessageType.TUNNEL_COMMIT:
            for storage in network["storages"][1:]:
                remote_entry = storage.require(
                    payload["tunnel_id"]
                )

                assert remote_entry.is_active

        return response

    manager.send = checked_send

    tunnel = await build(network)

    assert tunnel.state == TunnelState.ACTIVE


@pytest.mark.asyncio
async def test_source_has_all_confirmations(network):
    tunnel = await build(network)

    entry = network["storages"][0].require(
        tunnel.tunnel_id
    )

    expected = frozenset(
        identity.node_id
        for identity in network["identities"][1:]
    )

    assert entry.state_machine.confirmed_nodes == expected

    assert not entry.state_machine.pending_confirmations


@pytest.mark.asyncio
async def test_manager_preserves_selected_route(network):
    tunnel = await build(network)

    selected = network["manager"].get_selected_route(
        tunnel.tunnel_id
    )

    assert selected == network["selected"]


@pytest.mark.asyncio
async def test_manager_returns_active_tunnels(network):
    tunnel = await build(network)

    active = network["manager"].get_active_tunnels(
        network["destination"]
    )

    assert active == (tunnel,)


@pytest.mark.asyncio
async def test_manager_builds_multiple_tunnels(network):
    first = await build(network)
    second = await build(network)
    third = await build(network)

    assert len({
        first.tunnel_id,
        second.tunnel_id,
        third.tunnel_id,
    }) == 3

    active = network["manager"].get_active_tunnels(
        network["destination"]
    )

    assert len(active) == 3

    for storage in network["storages"]:
        assert len(storage) == 3


@pytest.mark.asyncio
async def test_manager_builds_selected_route(network):
    tunnel = await network[
        "manager"
    ].build_selected_route(
        network["selected"]
    )

    assert tunnel.state == TunnelState.ACTIVE

    assert network["selector"].calls == []


@pytest.mark.asyncio
async def test_route_selection_failure(network):
    manager = network["manager"]

    with pytest.raises(TunnelBuildError) as exc:
        await manager.build_tunnel(b"x" * 32)

    assert exc.value.code == "ROUTE_SELECTION_FAILED"

    assert len(manager.storage) == 0
    assert network["calls"] == []


@pytest.mark.asyncio
async def test_route_selection_timeout(network):
    manager = network["manager"]

    async def slow_select(*args, **kwargs):
        await asyncio.sleep(10)

    manager.route_selector.select_route = slow_select
    manager.build_timeout = 0.01

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "ROUTE_TIMEOUT"

    assert len(manager.storage) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failed_index",
    [1, 2, 3, 4],
)
async def test_manager_handles_unavailable_node(
    network,
    failed_index,
):
    failed_node_id = (
        network["identities"][failed_index].node_id
    )

    network["unavailable"].add(
        failed_node_id
    )

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "RELAY_UNAVAILABLE"

    assert exc.value.failed_node_id == failed_node_id

    assert not network["manager"]._routes

    for storage in network["storages"]:
        assert len(storage) == 0


@pytest.mark.asyncio
async def test_manager_build_timeout(network):
    manager = network["manager"]

    async def slow_send(*args):
        await asyncio.sleep(10)

    manager.send = slow_send
    manager.build_timeout = 0.01

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "BUILD_TIMEOUT"

    assert len(manager.storage) == 0
    assert not manager._routes


@pytest.mark.asyncio
async def test_manager_commit_timeout(network):
    manager = network["manager"]

    original_send = manager.send

    async def slow_commit(
        contact,
        message_type,
        payload,
    ):
        if message_type == MessageType.TUNNEL_COMMIT:
            await asyncio.sleep(10)

        return await original_send(
            contact,
            message_type,
            payload,
        )

    manager.send = slow_commit
    manager.build_timeout = 0.5

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "COMMIT_TIMEOUT"

    assert len(manager.storage) == 0
    assert not manager._routes


@pytest.mark.asyncio
async def test_manager_rejects_forged_build_proof(network):
    manager = network["manager"]

    original_send = manager.send

    async def forged_send(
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
            response["confirmations"][0]["signature"] = (
                b"x" * 64
            )

        return response_type, response

    manager.send = forged_send

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "VALIDATION_FAILED"

    assert len(manager.storage) == 0

    assert all(
        message_type != MessageType.TUNNEL_COMMIT
        for _, _, message_type in network["calls"]
    )


@pytest.mark.asyncio
async def test_manager_rejects_wrong_response_type(network):
    manager = network["manager"]

    async def invalid_send(*args):
        return MessageType.PONG, {}

    manager.send = invalid_send

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "INVALID_RESPONSE"

    assert len(manager.storage) == 0


@pytest.mark.asyncio
async def test_manager_rejects_wrong_tunnel_id(network):
    manager = network["manager"]

    async def invalid_send(*args):
        return (
            MessageType.TUNNEL_BUILD_FAIL,
            {
                "tunnel_id": b"x" * 16,
                "failed_node_id": (
                    network["identities"][1].node_id
                ),
                "code": "TEST_FAILURE",
                "reason": "Test failure",
            },
        )

    manager.send = invalid_send

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "INVALID_RESPONSE"

    assert len(manager.storage) == 0


@pytest.mark.asyncio
async def test_manager_rejects_unknown_failed_node(network):
    manager = network["manager"]

    async def invalid_send(
        contact,
        message_type,
        payload,
    ):
        return (
            MessageType.TUNNEL_BUILD_FAIL,
            {
                "tunnel_id": payload["tunnel_id"],
                "failed_node_id": b"x" * 32,
                "code": "TEST_FAILURE",
                "reason": "Test failure",
            },
        )

    manager.send = invalid_send

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "INVALID_RESPONSE"


@pytest.mark.asyncio
async def test_manager_handles_commit_failure(network):
    manager = network["manager"]

    original_send = manager.send

    async def failed_commit(
        contact,
        message_type,
        payload,
    ):
        if message_type == MessageType.TUNNEL_COMMIT:
            network["unavailable"].add(
                network["identities"][3].node_id
            )

        return await original_send(
            contact,
            message_type,
            payload,
        )

    manager.send = failed_commit

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "RELAY_UNAVAILABLE"

    assert exc.value.failed_node_id == (
        network["identities"][3].node_id
    )

    assert len(manager.storage) == 0
    assert not manager._routes


@pytest.mark.asyncio
async def test_manager_rejects_invalid_commit_ok(network):
    manager = network["manager"]

    original_send = manager.send

    async def invalid_commit_ok(
        contact,
        message_type,
        payload,
    ):
        response_type, response = await original_send(
            contact,
            message_type,
            payload,
        )

        if response_type == MessageType.TUNNEL_COMMIT_OK:
            response["tunnel_id"] = b"x" * 16

        return response_type, response

    manager.send = invalid_commit_ok

    with pytest.raises(TunnelBuildError) as exc:
        await build(network)

    assert exc.value.code == "INVALID_RESPONSE"

    assert len(manager.storage) == 0


@pytest.mark.asyncio
async def test_manager_cancellation(network):
    manager = network["manager"]

    started = asyncio.Event()

    async def slow_send(*args):
        started.set()

        await asyncio.sleep(10)

    manager.send = slow_send

    task = asyncio.create_task(
        build(network)
    )

    await asyncio.wait_for(
        started.wait(),
        timeout=1,
    )

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert len(manager.storage) == 0
    assert not manager._routes


@pytest.mark.asyncio
async def test_manager_cleanup_routes(network):
    manager = network["manager"]

    tunnel = await build(network)

    entry = manager.storage.require(
        tunnel.tunnel_id
    )

    entry.state_machine.begin_close(
        "test_close"
    )

    entry.state_machine.finish_close(
        "test_cleanup"
    )

    manager.storage.remove(
        tunnel.tunnel_id
    )

    assert manager.cleanup_routes() == 1

    assert manager.get_selected_route(
        tunnel.tunnel_id
    ) is None


@pytest.mark.asyncio
async def test_manager_unknown_route(network):
    assert network["manager"].get_selected_route(
        b"x" * 16
    ) is None


@pytest.mark.asyncio
async def test_manager_logging(network, caplog):
    with caplog.at_level("INFO"):
        await build(network)

    assert (
        "event=tunnel_source_build_started"
        in caplog.text
    )

    assert (
        "event=tunnel_source_build_confirmed"
        in caplog.text
    )

    assert (
        "event=tunnel_source_activated"
        in caplog.text
    )


def test_manager_storage_identity_mismatch(network):
    with pytest.raises(TunnelManagerError):
        TunnelManager(
            identity=network["identities"][0],
            storage=network["storages"][1],
            route_selector=network["selector"],
            send=network["manager"].send,
        )


@pytest.mark.parametrize(
    "timeout",
    [0, -1, True, float("inf"), float("nan"), 300],
)
def test_manager_invalid_timeout(network, timeout):
    with pytest.raises(TunnelManagerError):
        TunnelManager(
            identity=network["identities"][0],
            storage=network["storages"][0],
            route_selector=network["selector"],
            send=network["manager"].send,
            build_timeout=timeout,
        )


@pytest.mark.parametrize(
    "ttl",
    [0, -1, True, "300", 0x100000000],
)
def test_manager_invalid_ttl(network, ttl):
    with pytest.raises(TunnelManagerError):
        TunnelManager(
            identity=network["identities"][0],
            storage=network["storages"][0],
            route_selector=network["selector"],
            send=network["manager"].send,
            ttl_seconds=ttl,
        )


def test_manager_invalid_send_callback(network):
    with pytest.raises(TunnelManagerError):
        TunnelManager(
            identity=network["identities"][0],
            storage=network["storages"][0],
            route_selector=network["selector"],
            send=None,
        )


def test_manager_invalid_route_selector(network):
    with pytest.raises(TunnelManagerError):
        TunnelManager(
            identity=network["identities"][0],
            storage=network["storages"][0],
            route_selector=None,
            send=network["manager"].send,
        )
