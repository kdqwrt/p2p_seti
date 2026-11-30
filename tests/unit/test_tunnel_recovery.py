import asyncio

from unittest.mock import AsyncMock

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.protocol.contact import Contact
from p2p.transport.connection import RpcError
from p2p.tunnel.models import TunnelRoute
from p2p.tunnel.route_selector import SelectedRoute
from p2p.tunnel.recovery import (
    RouteFailureDetector,
    TunnelRecoveryError,
)


def make_contact(port: int) -> Contact:

    identity = NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )

    return Contact(
        node_id=identity.node_id,
        identity_algorithm="ed25519",
        identity_public_key=identity.public_key,
        host="127.0.0.1",
        port=port,
    )


@pytest.fixture
def selected():

    contacts = tuple(
        make_contact(9101 + index)
        for index in range(5)
    )

    route = TunnelRoute(
        source_node_id=contacts[0].node_id,
        relay_node_ids=tuple(
            contact.node_id
            for contact in contacts[1:4]
        ),
        destination_node_id=contacts[4].node_id,
    )

    return SelectedRoute(
        route=route,
        contacts=contacts,
    )


@pytest.mark.asyncio
async def test_all_participants_available(selected):

    detector = RouteFailureDetector(
        ping=AsyncMock(return_value=True)
    )

    result = await detector.diagnose(selected)

    assert result.all_available
    assert result.destination_available
    assert len(result.available_relays) == 3
    assert result.unavailable_relays == ()
    assert result.excluded_node_ids == set()


@pytest.mark.asyncio
@pytest.mark.parametrize("relay_index", [0, 1, 2])
async def test_unavailable_relay(
    selected,
    relay_index,
):

    failed = selected.relays[relay_index]

    async def ping(contact):
        return contact.node_id != failed.node_id

    detector = RouteFailureDetector(ping=ping)

    result = await detector.diagnose(selected)

    assert not result.all_available
    assert result.destination_available
    assert len(result.available_relays) == 2

    assert result.unavailable_relays == (
        failed.node_id,
    )

    assert result.excluded_node_ids == {
        failed.node_id
    }


@pytest.mark.asyncio
async def test_multiple_unavailable_relays(selected):

    failed_ids = {
        selected.relays[0].node_id,
        selected.relays[2].node_id,
    }

    async def ping(contact):
        return contact.node_id not in failed_ids

    detector = RouteFailureDetector(ping=ping)

    result = await detector.diagnose(selected)

    assert len(result.available_relays) == 1
    assert result.excluded_node_ids == failed_ids
    assert result.destination_available


@pytest.mark.asyncio
async def test_destination_unavailable(selected):

    async def ping(contact):
        return (
            contact.node_id
            != selected.destination.node_id
        )

    detector = RouteFailureDetector(ping=ping)

    result = await detector.diagnose(selected)

    assert not result.destination_available
    assert not result.all_available
    assert len(result.available_relays) == 3
    assert result.excluded_node_ids == set()


@pytest.mark.asyncio
async def test_all_participants_unavailable(selected):

    detector = RouteFailureDetector(
        ping=AsyncMock(return_value=False)
    )

    result = await detector.diagnose(selected)

    assert result.available_relays == ()
    assert len(result.unavailable_relays) == 3
    assert not result.destination_available


@pytest.mark.asyncio
async def test_source_is_not_checked(selected):

    ping = AsyncMock(return_value=True)

    detector = RouteFailureDetector(ping=ping)

    await detector.diagnose(selected)

    checked = {
        call.args[0].node_id
        for call in ping.await_args_list
    }

    assert selected.source.node_id not in checked
    assert checked == set(selected.route.nodes[1:])
    assert ping.await_count == 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error_type",
    [OSError, RpcError, TimeoutError, ValueError],
)
async def test_network_error_marks_relay_unavailable(
    selected,
    error_type,
):

    failed = selected.relays[1]

    async def ping(contact):

        if contact.node_id == failed.node_id:
            raise error_type("Test failure")

        return True

    detector = RouteFailureDetector(ping=ping)

    result = await detector.diagnose(selected)

    assert result.excluded_node_ids == {
        failed.node_id
    }

    assert result.destination_available


@pytest.mark.asyncio
async def test_diagnosis_timeout(selected):

    failed = selected.relays[0]

    async def ping(contact):

        if contact.node_id == failed.node_id:
            await asyncio.sleep(10)

        return True

    detector = RouteFailureDetector(
        ping=ping,
        timeout=0.05,
    )

    result = await detector.diagnose(selected)

    assert result.excluded_node_ids == {
        failed.node_id
    }


@pytest.mark.asyncio
async def test_parallelism_is_limited(selected):

    active = 0
    maximum = 0

    async def ping(contact):

        nonlocal active, maximum

        active += 1
        maximum = max(maximum, active)

        try:
            await asyncio.sleep(0.01)
            return True

        finally:
            active -= 1

    detector = RouteFailureDetector(
        ping=ping,
        alpha=2,
    )

    result = await detector.diagnose(selected)

    assert result.all_available
    assert maximum == 2


@pytest.mark.asyncio
async def test_invalid_ping_result(selected):

    detector = RouteFailureDetector(
        ping=AsyncMock(return_value=1)
    )

    result = await detector.diagnose(selected)

    assert not result.all_available
    assert len(result.unavailable_relays) == 3


@pytest.mark.asyncio
async def test_cancellation_propagates(selected):

    started = asyncio.Event()

    async def ping(contact):

        started.set()
        await asyncio.sleep(10)
        return True

    detector = RouteFailureDetector(ping=ping)

    task = asyncio.create_task(
        detector.diagnose(selected)
    )

    await started.wait()

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_invalid_route():

    detector = RouteFailureDetector(
        ping=AsyncMock(return_value=True)
    )

    with pytest.raises(TunnelRecoveryError):
        await detector.diagnose(None)


@pytest.mark.parametrize(
    "timeout",
    [0, -1, True, float("inf"), float("nan")],
    ids=["zero", "negative", "bool", "inf", "nan"],
)
def test_invalid_timeout(timeout):

    with pytest.raises(ValueError):

        RouteFailureDetector(
            ping=AsyncMock(),
            timeout=timeout,
        )


@pytest.mark.parametrize("alpha", [0, -1, True, 1.5])
def test_invalid_alpha(alpha):

    with pytest.raises(ValueError):

        RouteFailureDetector(
            ping=AsyncMock(),
            alpha=alpha,
        )


def test_invalid_ping_callback():

    with pytest.raises(ValueError):

        RouteFailureDetector(ping=None)
