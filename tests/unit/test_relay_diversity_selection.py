"""Sprint 7: subnet diversity integrated into route selection."""

from dataclasses import replace

import pytest

from p2p.tunnel.relay_profiles import RelayProfileStore

from p2p.tunnel.relay_diversity import (
    describe_route_diversity,
)

from p2p.tunnel.route_selector import (
    RouteSelectionError,
)

from test_tunnel_route_selector import (
    contacts,
    make_selector,
)


@pytest.fixture
def diverse_contacts(contacts):

    hosts = [
        "10.0.10.1",
        "10.0.1.11",
        "10.0.1.12",
        "10.0.1.13",
        "10.0.1.14",
        "10.0.2.11",
        "10.0.2.12",
        "10.0.3.11",
        "10.0.3.12",
        "10.0.20.1",
    ]

    return [
        replace(contact, host=host)

        for contact, host in zip(
            contacts,
            hosts,
            strict=True,
        )
    ]


def prepare_profiles(contacts):

    store = RelayProfileStore()

    for index, contact in enumerate(
        contacts[1:-1],
        start=1,
    ):

        store.observe(
            contact,
            successful=True,
            latency_ms=index * 20,
        )

    return store


def make_rated_selector(
    contacts,
    mode,
    **kwargs,
):

    return make_selector(
        contacts,
        strategy="rated",
        relay_profiles=prepare_profiles(
            contacts
        ),
        diversity_mode=mode,
        **kwargs,
    )


def test_default_diversity_mode(contacts):

    selector = make_selector(contacts)

    assert selector.diversity_mode == "off"


@pytest.mark.parametrize(
    "mode",
    [
        "",
        "unknown",
        "STRICT",
        None,
        True,
        123,
    ],
)
def test_invalid_diversity_mode(
    contacts,
    mode,
):

    with pytest.raises(ValueError):

        make_selector(
            contacts,
            diversity_mode=mode,
        )


@pytest.mark.asyncio
async def test_off_allows_concentration(
    diverse_contacts,
):

    selector = make_rated_selector(
        diverse_contacts,
        "off",
    )

    selected = await selector.select_route(
        diverse_contacts[-1].node_id
    )

    metrics = describe_route_diversity(
        selected.relays
    )

    assert metrics["distinct_subnets"] == 1

    assert metrics["max_subnet_share"] == 1.0

    assert selected.relays == tuple(
        diverse_contacts[1:4]
    )


@pytest.mark.asyncio
async def test_prefer_distinct_subnets(
    diverse_contacts,
):

    selector = make_rated_selector(
        diverse_contacts,
        "prefer",
    )

    selected = await selector.select_route(
        diverse_contacts[-1].node_id
    )

    metrics = describe_route_diversity(
        selected.relays
    )

    assert metrics["distinct_subnets"] == 3

    assert metrics["all_distinct_subnets"]

    assert selected.relays == (
        diverse_contacts[1],
        diverse_contacts[5],
        diverse_contacts[7],
    )


@pytest.mark.asyncio
async def test_strict_distinct_subnets(
    diverse_contacts,
):

    selector = make_rated_selector(
        diverse_contacts,
        "strict",
    )

    selected = await selector.select_route(
        diverse_contacts[-1].node_id
    )

    metrics = describe_route_diversity(
        selected.relays
    )

    assert metrics["all_distinct_subnets"]

    assert metrics["max_relays_per_subnet"] == 1


@pytest.mark.asyncio
async def test_strict_rejects_insufficient_subnets(
    contacts,
):

    selector = make_rated_selector(
        contacts,
        "strict",
    )

    with pytest.raises(
        RouteSelectionError,
        match="Not enough available relays",
    ):

        await selector.select_route(
            contacts[-1].node_id
        )


@pytest.mark.asyncio
async def test_prefer_fallback(
    contacts,
):

    selector = make_rated_selector(
        contacts,
        "prefer",
    )

    selected = await selector.select_route(
        contacts[-1].node_id
    )

    assert len(selected.relays) == 3

    metrics = describe_route_diversity(
        selected.relays
    )

    assert metrics["distinct_subnets"] == 1


@pytest.mark.asyncio
async def test_strict_respects_excluded_nodes(
    diverse_contacts,
):

    excluded = {
        diverse_contacts[1].node_id,
    }

    selector = make_rated_selector(
        diverse_contacts,
        "strict",
    )

    selected = await selector.select_route(
        diverse_contacts[-1].node_id,
        excluded_node_ids=excluded,
    )

    assert not excluded.intersection(
        selected.route.relay_node_ids
    )

    assert describe_route_diversity(
        selected.relays
    )["all_distinct_subnets"]


@pytest.mark.asyncio
async def test_strict_respects_availability(
    diverse_contacts,
):

    unavailable = {
        diverse_contacts[1].node_id,
        diverse_contacts[5].node_id,
    }

    selector = make_rated_selector(
        diverse_contacts,
        "strict",
        unavailable=unavailable,
    )

    selected = await selector.select_route(
        diverse_contacts[-1].node_id
    )

    assert not unavailable.intersection(
        selected.route.relay_node_ids
    )

    assert describe_route_diversity(
        selected.relays
    )["all_distinct_subnets"]


@pytest.mark.asyncio
async def test_strict_filters_source_endpoint_first(
    diverse_contacts,
):

    modified = list(diverse_contacts)

    modified[0] = replace(
        modified[0],
        host=modified[1].host,
        port=modified[1].port,
    )

    selector = make_rated_selector(
        modified,
        "strict",
    )

    selected = await selector.select_route(
        modified[-1].node_id
    )

    assert modified[1] not in selected.relays

    assert modified[2] in selected.relays

    assert describe_route_diversity(
        selected.relays
    )["all_distinct_subnets"]


@pytest.mark.asyncio
async def test_strict_filters_destination_endpoint_first(
    diverse_contacts,
):

    modified = list(diverse_contacts)

    modified[-1] = replace(
        modified[-1],
        host=modified[1].host,
        port=modified[1].port,
    )

    selector = make_rated_selector(
        modified,
        "strict",
    )

    selected = await selector.select_route(
        modified[-1].node_id
    )

    assert modified[1] not in selected.relays

    assert modified[2] in selected.relays

    assert describe_route_diversity(
        selected.relays
    )["all_distinct_subnets"]


@pytest.mark.asyncio
async def test_random_strict_combination(
    diverse_contacts,
):

    selector = make_selector(
        diverse_contacts,
        strategy="random",
        diversity_mode="strict",
    )

    selected = await selector.select_route(
        diverse_contacts[-1].node_id
    )

    assert describe_route_diversity(
        selected.relays
    )["all_distinct_subnets"]


@pytest.mark.asyncio
async def test_diversity_logging(
    diverse_contacts,
    caplog,
):

    selector = make_rated_selector(
        diverse_contacts,
        "strict",
    )

    caplog.set_level("INFO")

    await selector.select_route(
        diverse_contacts[-1].node_id
    )

    assert (
        "event=tunnel_route_diversity"
        in caplog.text
    )

    assert "mode=strict" in caplog.text

    assert "distinct_subnets=3" in caplog.text

    assert "max_relays_per_subnet=1" in caplog.text