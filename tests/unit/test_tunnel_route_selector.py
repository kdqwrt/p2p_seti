
import asyncio
from unittest.mock import AsyncMock

import pytest

from p2p.identity.identity import calculate_node_id
from p2p.protocol.contact import Contact
from p2p.routing.lookup import LookupResult
from p2p.tunnel.models import TunnelRoute
from p2p.tunnel.route_selector import (
    RouteSelector,
    SelectedRoute,
    RouteSelectionError,
)


def make_contact(index: int) -> Contact:
    public_key = index.to_bytes(32, "big")

    return Contact(
        node_id=calculate_node_id(public_key),
        identity_algorithm="ed25519",
        identity_public_key=public_key,
        host="127.0.0.1",
        port=9100 + index,
    )


@pytest.fixture
def contacts():
    return [
        make_contact(index)
        for index in range(1, 11)
    ]


def make_result(
    target: bytes,
    contacts: list[Contact],
) -> LookupResult:
    return LookupResult(
        target_node_id=target,
        closest_contacts=contacts,
        found=any(
            contact.node_id == target
            for contact in contacts
        ),
        rpc_count=3,
        iterations=2,
        timeouts=0,
        duration_ms=10.0,
    )


def make_selector(
    contacts,
    *,
    discovered=None,
    unavailable=None,
    **kwargs,
):
    if discovered is None:
        discovered = contacts

    unavailable = set(unavailable or ())

    async def lookup(target):
        return make_result(
            target,
            list(discovered),
        )

    async def ping(contact):
        return contact.node_id not in unavailable

    selector = RouteSelector(
        local_contact=contacts[0],
        lookup=AsyncMock(side_effect=lookup),
        ping=AsyncMock(side_effect=ping),
        **kwargs,
    )

    return selector


@pytest.mark.asyncio
async def test_select_route(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert isinstance(selected, SelectedRoute)
    assert selected.route.relay_count == 3
    assert selected.route.hop_count == 4
    assert len(selected.contacts) == 5

    assert selected.source == contacts[0]
    assert selected.destination == contacts[-1]


@pytest.mark.asyncio
async def test_route_has_no_duplicate_nodes(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert len(set(selected.route.nodes)) == 5


@pytest.mark.asyncio
async def test_source_is_not_relay(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert contacts[0].node_id not in (
        selected.route.relay_node_ids
    )


@pytest.mark.asyncio
async def test_destination_is_not_relay(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert contacts[-1].node_id not in (
        selected.route.relay_node_ids
    )


@pytest.mark.asyncio
async def test_unavailable_relays_are_excluded(contacts):
    unavailable = {
        contacts[1].node_id,
        contacts[2].node_id,
    }

    selector = make_selector(
        contacts,
        unavailable=unavailable,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert not unavailable.intersection(
        selected.route.relay_node_ids
    )


@pytest.mark.asyncio
async def test_excluded_relays_are_not_selected(contacts):
    excluded = {
        contacts[1].node_id,
        contacts[2].node_id,
    }

    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id,
        excluded_node_ids=excluded,
    )

    assert not excluded.intersection(
        selected.route.relay_node_ids
    )


@pytest.mark.asyncio
async def test_not_enough_relays(contacts):
    selector = make_selector(
        contacts,
        discovered=[
            contacts[0],
            contacts[1],
            contacts[2],
            contacts[-1],
        ],
    )

    with pytest.raises(
        RouteSelectionError,
        match="Not enough available relays",
    ):
        await selector.select_route(
            contacts[-1].node_id
        )


@pytest.mark.asyncio
async def test_all_relays_unavailable(contacts):
    selector = make_selector(
        contacts,
        unavailable={
            contact.node_id
            for contact in contacts[1:-1]
        },
    )

    with pytest.raises(
        RouteSelectionError,
        match="Not enough available relays",
    ):
        await selector.select_route(
            contacts[-1].node_id
        )


@pytest.mark.asyncio
async def test_destination_not_found(contacts):
    selector = make_selector(
        contacts,
        discovered=contacts[:-1],
    )

    with pytest.raises(
        RouteSelectionError,
        match="Destination was not found",
    ):
        await selector.select_route(
            contacts[-1].node_id
        )


@pytest.mark.asyncio
async def test_destination_unavailable(contacts):
    selector = make_selector(
        contacts,
        unavailable={
            contacts[-1].node_id
        },
    )

    with pytest.raises(
        RouteSelectionError,
        match="Destination is unavailable",
    ):
        await selector.select_route(
            contacts[-1].node_id
        )


@pytest.mark.asyncio
async def test_reject_local_destination(contacts):
    selector = make_selector(contacts)

    with pytest.raises(
        RouteSelectionError,
        match="local node",
    ):
        await selector.select_route(
            contacts[0].node_id
        )


@pytest.mark.asyncio
async def test_duplicate_candidates(contacts):
    selector = make_selector(
        contacts,
        discovered=contacts * 3,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert len(set(selected.route.nodes)) == 5


@pytest.mark.asyncio
async def test_exactly_three_available_relays(contacts):
    selector = make_selector(
        contacts,
        discovered=[
            contacts[0],
            contacts[1],
            contacts[2],
            contacts[3],
            contacts[-1],
        ],
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert set(selected.route.relay_node_ids) == {
        contacts[1].node_id,
        contacts[2].node_id,
        contacts[3].node_id,
    }


@pytest.mark.asyncio
async def test_custom_relay_count(contacts):
    selector = make_selector(
        contacts,
        relay_count=5,
        max_hops=6,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.route.relay_count == 5
    assert selected.route.hop_count == 6


@pytest.mark.asyncio
async def test_first_hop(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.first_hop == selected.relays[0]

    assert selected.first_hop.node_id == (
        selected.route.next_hop(
            contacts[0].node_id
        )
    )


@pytest.mark.asyncio
async def test_get_contact(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    for contact in selected.contacts:
        assert selected.get_contact(
            contact.node_id
        ) == contact


@pytest.mark.asyncio
async def test_unknown_contact(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    with pytest.raises(RouteSelectionError):
        selected.get_contact(
            make_contact(100).node_id
        )


@pytest.mark.asyncio
async def test_lookup_is_used(contacts):
    selector = make_selector(contacts)

    await selector.select_route(
        contacts[-1].node_id
    )

    assert selector.lookup.await_count == 6

    assert (
        selector.lookup.await_args_list[0].args[0]
        == contacts[-1].node_id
    )


@pytest.mark.asyncio
async def test_all_selected_nodes_are_checked(contacts):
    selector = make_selector(contacts)

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    checked = {
        call.args[0].node_id
        for call in selector.ping.await_args_list
    }

    for contact in selected.contacts[1:]:
        assert contact.node_id in checked


@pytest.mark.asyncio
async def test_discovery_from_multiple_lookups(contacts):
    selector = make_selector(contacts)

    async def lookup(target):
        if target == contacts[-1].node_id:
            return make_result(
                target,
                [
                    contacts[1],
                    contacts[-1],
                ],
            )

        return make_result(
            target,
            [
                contacts[2],
                contacts[3],
                contacts[4],
            ],
        )

    selector.lookup = AsyncMock(
        side_effect=lookup
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.route.relay_count == 3


@pytest.mark.asyncio
async def test_failed_ping_does_not_stop_selection(contacts):
    selector = make_selector(contacts)

    async def ping(contact):
        if contact == contacts[1]:
            raise OSError("Connection refused")

        return True

    selector.ping = AsyncMock(
        side_effect=ping
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert contacts[1].node_id not in (
        selected.route.relay_node_ids
    )


@pytest.mark.asyncio
async def test_failed_lookup_does_not_stop_discovery(contacts):
    selector = make_selector(contacts)

    async def lookup(target):
        if target == contacts[-1].node_id:
            raise OSError("Connection refused")

        return make_result(
            target,
            contacts,
        )

    selector.lookup = AsyncMock(
        side_effect=lookup
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.route.relay_count == 3


@pytest.mark.asyncio
async def test_route_selection_timeout(contacts):
    selector = make_selector(
        contacts,
        selection_timeout=0.01,
    )

    async def slow_lookup(target):
        await asyncio.sleep(1)

        return make_result(
            target,
            contacts,
        )

    selector.lookup = AsyncMock(
        side_effect=slow_lookup
    )

    with pytest.raises(
        RouteSelectionError,
        match="timed out",
    ):
        await selector.select_route(
            contacts[-1].node_id
        )


@pytest.mark.asyncio
async def test_cancellation_is_propagated(contacts):
    selector = make_selector(contacts)

    selector.lookup = AsyncMock(
        side_effect=asyncio.CancelledError
    )

    with pytest.raises(asyncio.CancelledError):
        await selector.select_route(
            contacts[-1].node_id
        )


@pytest.mark.asyncio
async def test_ping_concurrency_limit(contacts):
    selector = make_selector(
        contacts,
        alpha=2,
    )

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

    selector.ping = AsyncMock(
        side_effect=ping
    )

    await selector.select_route(
        contacts[-1].node_id
    )

    assert maximum <= 2


@pytest.mark.asyncio
async def test_duplicate_endpoints_are_excluded(contacts):
    duplicate = Contact(
        node_id=contacts[2].node_id,
        identity_algorithm="ed25519",
        identity_public_key=(
            contacts[2].identity_public_key
        ),
        host=contacts[1].host,
        port=contacts[1].port,
    )

    discovered = [
        contacts[1],
        duplicate,
        contacts[3],
        contacts[4],
        contacts[-1],
    ]

    selector = make_selector(
        contacts,
        discovered=discovered,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    endpoints = {
        (contact.host, contact.port)
        for contact in selected.contacts
    }

    assert len(endpoints) == 5


@pytest.mark.asyncio
async def test_route_selection_logging(
    contacts,
    caplog,
):
    caplog.set_level("INFO")

    selector = make_selector(contacts)

    await selector.select_route(
        contacts[-1].node_id
    )

    assert "event=tunnel_route_selected" in caplog.text
    assert "strategy=random_verified" in caplog.text
    assert "relays=3" in caplog.text
    assert "hops=4" in caplog.text


@pytest.mark.parametrize(
    "relay_count",
    [0, 1, 2, -1, True, 3.5],
)
def test_invalid_relay_count(
    contacts,
    relay_count,
):
    with pytest.raises(ValueError):
        make_selector(
            contacts,
            relay_count=relay_count,
        )


@pytest.mark.parametrize(
    "max_hops",
    [0, 1, 3, 256, True],
)
def test_invalid_max_hops(
    contacts,
    max_hops,
):
    with pytest.raises(ValueError):
        make_selector(
            contacts,
            max_hops=max_hops,
        )


@pytest.mark.parametrize(
    "alpha",
    [0, -1, True, 1.5],
)
def test_invalid_alpha(contacts, alpha):
    with pytest.raises(ValueError):
        make_selector(
            contacts,
            alpha=alpha,
        )


@pytest.mark.parametrize(
    "attempts",
    [0, -1, True],
)
def test_invalid_discovery_attempts(
    contacts,
    attempts,
):
    with pytest.raises(ValueError):
        make_selector(
            contacts,
            discovery_attempts=attempts,
        )


def test_invalid_selection_timeout(contacts):
    with pytest.raises(ValueError):
        make_selector(
            contacts,
            selection_timeout=0,
        )


def test_selected_route_contact_mismatch(contacts):
    route = TunnelRoute(
        source_node_id=contacts[0].node_id,
        relay_node_ids=tuple(
            contact.node_id
            for contact in contacts[1:4]
        ),
        destination_node_id=contacts[-1].node_id,
    )

    with pytest.raises(
        RouteSelectionError,
        match="Contacts do not match",
    ):
        SelectedRoute(
            route=route,
            contacts=tuple(contacts[:5]),
        )
