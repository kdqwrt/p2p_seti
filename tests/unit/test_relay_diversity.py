"""Sprint 7: relay subnet diversity tests."""

from dataclasses import replace

import pytest

from test_relay_profiles import make_contact

from p2p.tunnel.relay_diversity import (
    validate_diversity_mode,
    order_diverse_candidates,
    describe_route_diversity,
)


@pytest.fixture
def candidates():

    return [
        make_contact(1, "10.0.1.10"),
        make_contact(2, "10.0.1.20"),
        make_contact(3, "10.0.1.30"),
        make_contact(4, "10.0.2.10"),
        make_contact(5, "10.0.3.10"),
        make_contact(6, "10.0.2.20"),
    ]


@pytest.mark.parametrize(
    "mode",
    ["off", "prefer", "strict"],
)
def test_valid_modes(mode):

    validate_diversity_mode(mode)


@pytest.mark.parametrize(
    "mode",
    [
        "",
        "unknown",
        "STRICT",
        None,
        True,
        123,
        [],
    ],
)
def test_invalid_modes(mode):

    with pytest.raises(ValueError):

        validate_diversity_mode(mode)


def test_off_preserves_order(candidates):

    result = order_diverse_candidates(
        candidates,
        mode="off",
    )

    assert result == candidates

    assert result is not candidates


def test_prefer_distinct_subnets(candidates):

    result = order_diverse_candidates(
        candidates,
        mode="prefer",
    )

    assert result[:3] == [
        candidates[0],
        candidates[3],
        candidates[4],
    ]


def test_prefer_preserves_all_candidates(
    candidates,
):

    result = order_diverse_candidates(
        candidates,
        mode="prefer",
    )

    assert len(result) == len(candidates)

    assert {
        item.node_id
        for item in result
    } == {
        item.node_id
        for item in candidates
    }


def test_strict_excludes_repeated_subnets(
    candidates,
):

    result = order_diverse_candidates(
        candidates,
        mode="strict",
    )

    assert result == [
        candidates[0],
        candidates[3],
        candidates[4],
    ]


def test_prefer_fallback_same_subnet(
    candidates,
):

    same_subnet = candidates[:3]

    result = order_diverse_candidates(
        same_subnet,
        mode="prefer",
    )

    assert result == same_subnet


def test_strict_same_subnet(candidates):

    result = order_diverse_candidates(
        candidates[:3],
        mode="strict",
    )

    assert result == [candidates[0]]


def test_unknown_subnet_prefer(candidates):

    unknown = replace(
        candidates[0],
        host="localhost",
    )

    result = order_diverse_candidates(
        [unknown, candidates[3], candidates[4]],
        mode="prefer",
    )

    assert result == [
        candidates[3],
        candidates[4],
        unknown,
    ]


def test_unknown_subnet_strict(candidates):

    unknown = replace(
        candidates[0],
        host="localhost",
    )

    result = order_diverse_candidates(
        [unknown, candidates[3]],
        mode="strict",
    )

    assert result == [candidates[3]]


def test_ipv6_diversity():

    candidates = [
        make_contact(1, "2001:db8:1::1"),
        make_contact(2, "2001:db8:1::2"),
        make_contact(3, "2001:db8:2::1"),
    ]

    result = order_diverse_candidates(
        candidates,
        mode="strict",
    )

    assert result == [
        candidates[0],
        candidates[2],
    ]


def test_ipv4_mapped_ipv6():

    candidates = [
        make_contact(1, "10.0.1.10"),
        make_contact(2, "::ffff:10.0.1.20"),
        make_contact(3, "10.0.2.10"),
    ]

    result = order_diverse_candidates(
        candidates,
        mode="strict",
    )

    assert result == [
        candidates[0],
        candidates[2],
    ]


@pytest.mark.parametrize(
    "mode",
    ["off", "prefer", "strict"],
)
def test_empty_candidates(mode):

    assert order_diverse_candidates(
        [],
        mode=mode,
    ) == []


def test_original_order_not_modified(
    candidates,
):

    before = list(candidates)

    order_diverse_candidates(
        candidates,
        mode="prefer",
    )

    assert candidates == before


def test_priority_inside_subnet(candidates):

    reordered = [
        candidates[2],
        candidates[1],
        candidates[0],
        candidates[3],
        candidates[4],
    ]

    result = order_diverse_candidates(
        reordered,
        mode="strict",
    )

    assert result[0] == candidates[2]


def test_diversity_metrics_same_subnet(
    candidates,
):

    result = describe_route_diversity(
        candidates[:3]
    )

    assert result["relay_count"] == 3

    assert result["distinct_subnets"] == 1

    assert result["max_relays_per_subnet"] == 3

    assert result["max_subnet_share"] == 1.0

    assert result["diversity_ratio"] == (
        pytest.approx(1 / 3)
    )

    assert not result["all_distinct_subnets"]


def test_diversity_metrics_distinct(
    candidates,
):

    result = describe_route_diversity([
        candidates[0],
        candidates[3],
        candidates[4],
    ])

    assert result["relay_count"] == 3

    assert result["distinct_subnets"] == 3

    assert result["max_relays_per_subnet"] == 1

    assert result["max_subnet_share"] == (
        pytest.approx(1 / 3)
    )

    assert result["diversity_ratio"] == 1.0

    assert result["all_distinct_subnets"]


def test_diversity_metrics_unknown(
    candidates,
):

    unknown = replace(
        candidates[0],
        host="localhost",
    )

    result = describe_route_diversity([
        unknown,
        candidates[3],
    ])

    assert result["unknown_subnet_count"] == 1

    assert result["distinct_subnets"] == 1

    assert result["diversity_ratio"] == 0.5

    assert not result["all_distinct_subnets"]


def test_diversity_metrics_empty():

    result = describe_route_diversity([])

    assert result["relay_count"] == 0

    assert result["distinct_subnets"] == 0

    assert result["max_subnet_share"] == 0.0

    assert result["diversity_ratio"] == 0.0

    assert not result["all_distinct_subnets"]