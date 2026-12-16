from dataclasses import replace

import pytest

from p2p.tunnel.relay_profiles import RelayProfileStore

from p2p.tunnel.relay_rating import calculate_relay_rating

from p2p.tunnel.route_selector import RouteSelectionError

from test_tunnel_route_selector import (
    contacts,
    make_selector,
)


def make_profiles(contacts):

    store = RelayProfileStore()

    for index, contact in enumerate(
        contacts[1:-1],
        start=1,
    ):

        store.observe(
            contact,
            successful=True,
            latency_ms=index * 50,
        )

    return store


def test_default_strategy(contacts):

    selector = make_selector(contacts)

    assert selector.strategy == "random"


@pytest.mark.parametrize(
    "strategy",
    [
        "",
        "unknown",
        "RATED",
        None,
        True,
        123,
    ],
)
def test_invalid_strategy(contacts, strategy):

    with pytest.raises(ValueError):

        make_selector(
            contacts,
            strategy=strategy,
        )


def test_rated_requires_profiles(contacts):

    with pytest.raises(ValueError):

        make_selector(
            contacts,
            strategy="rated",
        )


@pytest.mark.asyncio
async def test_rated_selects_best_relays(contacts):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.relays == tuple(
        contacts[1:4]
    )


@pytest.mark.asyncio
async def test_rated_descending_order(contacts):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    ratings = [
        calculate_relay_rating(
            store.get(contact.node_id)
        )
        for contact in selected.relays
    ]

    assert ratings == sorted(
        ratings,
        reverse=True,
    )


@pytest.mark.asyncio
async def test_rated_excludes_unavailable(contacts):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
        unavailable={
            contacts[1].node_id,
        },
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.relays == tuple(
        contacts[2:5]
    )


@pytest.mark.asyncio
async def test_rated_respects_excluded_nodes(contacts):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    selected = await selector.select_route(
        contacts[-1].node_id,
        excluded_node_ids={
            contacts[1].node_id,
            contacts[2].node_id,
        },
    )

    assert selected.relays == tuple(
        contacts[3:6]
    )


@pytest.mark.asyncio
async def test_rated_unknown_profiles(contacts):

    store = RelayProfileStore()

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert len(selected.relays) == 3

    assert len(set(selected.route.nodes)) == 5


@pytest.mark.asyncio
async def test_random_preserves_shuffle(
    contacts,
    monkeypatch,
):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="random",
        relay_profiles=store,
    )

    # Deterministic shuffle for testing.
    monkeypatch.setattr(
        selector._random,
        "shuffle",
        lambda items: items.reverse(),
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.relays == tuple(
        reversed(contacts[-4:-1])
    )


@pytest.mark.asyncio
async def test_equal_ratings_preserve_shuffle(
    contacts,
    monkeypatch,
):

    store = RelayProfileStore()

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    monkeypatch.setattr(
        selector._random,
        "shuffle",
        lambda items: items.reverse(),
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert selected.relays == tuple(
        reversed(contacts[-4:-1])
    )


@pytest.mark.asyncio
async def test_rated_respects_unique_endpoints(
    contacts,
):

    store = make_profiles(contacts)

    duplicate = replace(
        contacts[2],
        host=contacts[1].host,
        port=contacts[1].port,
    )

    discovered = [
        contacts[0],
        contacts[1],
        duplicate,
        *contacts[3:],
    ]

    selector = make_selector(
        contacts,
        discovered=discovered,
        strategy="rated",
        relay_profiles=store,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    endpoints = {
        (contact.host, contact.port)
        for contact in selected.contacts
    }

    assert len(endpoints) == 5

    assert contacts[1] in selected.relays

    assert duplicate not in selected.relays


@pytest.mark.asyncio
async def test_rated_insufficient_candidates(
    contacts,
):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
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
async def test_rated_logging(
    contacts,
    caplog,
):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    caplog.set_level("INFO")

    await selector.select_route(
        contacts[-1].node_id
    )

    assert "strategy=rated_verified" in caplog.text

    assert "event=tunnel_route_selected" in caplog.text


@pytest.mark.asyncio
async def test_rated_prefers_reliable_candidate(
    contacts,
):

    store = make_profiles(contacts)

    fastest = contacts[1]

    for _ in range(10):

        store.observe(
            fastest,
            successful=False,
        )

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert fastest not in selected.relays


@pytest.mark.asyncio
async def test_rated_checks_selected_candidates(
    contacts,
):

    store = make_profiles(contacts)

    selector = make_selector(
        contacts,
        strategy="rated",
        relay_profiles=store,
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    checked = {
        call.args[0].node_id
        for call in selector.ping.await_args_list
    }

    for contact in selected.relays:

        assert contact.node_id in checked