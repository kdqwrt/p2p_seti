
import json

import pytest

from unittest.mock import AsyncMock

from p2p.cli.console import NodeConsole

from p2p.tunnel.relay_rating import (
    calculate_relay_rating,
)

from test_file_network_ake import file_nodes


pytestmark = pytest.mark.asyncio


def parse_profiles(output):

    records = [
        json.loads(
            line.removeprefix(
                "DIAGNOSTIC_JSON "
            )
        )

        for line in output.splitlines()

        if line.startswith(
            "DIAGNOSTIC_JSON "
        )
    ]

    assert len(records) == 1

    assert records[0]["command"] == "profiles"

    return records[0]


async def test_profiles_command_registered(
    file_nodes,
):

    console = NodeConsole(
        file_nodes[0]
    )

    assert "profiles" in console.commands


async def test_profiles_help(
    file_nodes,
    capsys,
):

    console = NodeConsole(
        file_nodes[0]
    )

    await console.execute("help")

    assert "profiles [RequestID]" in (
        capsys.readouterr().out
    )


async def test_profiles_empty(
    file_nodes,
    capsys,
):

    console = NodeConsole(
        file_nodes[0]
    )

    await console.execute(
        "profiles empty_01"
    )

    result = parse_profiles(
        capsys.readouterr().out
    )

    assert result["ok"] is True

    assert result["schema_version"] == 1

    assert result["request_id"] == "empty_01"

    assert result["profile_count"] == 0

    assert result["profiles"] == []

    assert result["strategy"] == "random"


async def test_profiles_real_observation(
    file_nodes,
    capsys,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    assert await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    console = NodeConsole(source)

    capsys.readouterr()

    await console.execute(
        "profiles real_01"
    )

    result = parse_profiles(
        capsys.readouterr().out
    )

    assert result["profile_count"] == 1

    profile = result["profiles"][0]

    assert profile["node_id"] == (
        candidate.identity.node_id.hex()
    )

    assert profile["successes"] == 1

    assert profile["failures"] == 0

    assert profile["success_ema"] == 1.0

    assert profile["latency_ema_ms"] >= 0

    assert 0 <= profile["rating"] <= 1

    assert profile["subnet"] == (
        "127.0.0.0/24"
    )


async def test_profiles_rating_accuracy(
    file_nodes,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    profile = source.relay_profiles.observe(
        candidate.local_contact,
        successful=True,
        latency_ms=50,
    )

    snapshot = source.get_relay_profiles()

    assert len(snapshot) == 1

    assert snapshot[0]["rating"] == (
        pytest.approx(
            calculate_relay_rating(profile)
        )
    )

    assert snapshot[0]["rating"] == (
        pytest.approx(0.9)
    )


async def test_profiles_sorted_by_rating(
    file_nodes,
    capsys,
):

    source = file_nodes[0]

    for index, latency in (
        (1, 200),
        (2, 20),
        (3, 100),
    ):

        source.relay_profiles.observe(
            file_nodes[index].local_contact,
            successful=True,
            latency_ms=latency,
        )

    console = NodeConsole(source)

    await console.execute(
        "profiles sorted_01"
    )

    result = parse_profiles(
        capsys.readouterr().out
    )

    assert result["profile_count"] == 3

    ratings = [
        item["rating"]
        for item in result["profiles"]
    ]

    assert ratings == sorted(
        ratings,
        reverse=True,
    )

    assert result["profiles"][0]["node_id"] == (
        file_nodes[2].identity.node_id.hex()
    )


async def test_profiles_failure_statistics(
    file_nodes,
    monkeypatch,
    capsys,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    monkeypatch.setattr(
        source,

        "ping",

        AsyncMock(
            side_effect=[
                100.0,
                OSError("Temporary failure"),
                OSError("Temporary failure"),
            ]
        ),
    )

    assert await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    assert not await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    assert not await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    console = NodeConsole(source)

    capsys.readouterr()

    await console.execute(
        "profiles failure_01"
    )

    result = parse_profiles(
        capsys.readouterr().out
    )

    item = result["profiles"][0]

    assert item["observations"] == 3

    assert item["successes"] == 1

    assert item["failures"] == 2

    assert item["consecutive_failures"] == 2

    assert item["success_ema"] == (
        pytest.approx(0.64)
    )

    assert item["latency_ema_ms"] == 100

    assert item["rating"] == pytest.approx(
        0.5 * 0.64
        + 0.3 / 2
        + 0.2 / 3
    )


@pytest.mark.parametrize(
    "command",
    [
        "profiles first second",
        'profiles "invalid request id"',
        "profiles " + "x" * 65,
    ],
)
async def test_profiles_invalid_arguments(
    file_nodes,
    capsys,
    command,
):

    console = NodeConsole(
        file_nodes[0]
    )

    await console.execute(command)

    assert "Error:" in (
        capsys.readouterr().out
    )


async def test_profiles_configuration(
    file_nodes,
    capsys,
):

    source = file_nodes[0]

    console = NodeConsole(source)

    await console.execute(
        "profiles config_01"
    )

    result = parse_profiles(
        capsys.readouterr().out
    )

    assert result["ema_alpha"] == (
        source.config.relay_profile_ema_alpha
    )

    assert result["max_profiles"] == (
        source.config.relay_profile_max_entries
    )

    assert result["ttl_seconds"] == (
        source.config.relay_profile_ttl_seconds
    )

    assert result["strategy"] == (
        source.route_selector.strategy
    )

    assert result["timestamp_ns"] > 0

    assert result["monotonic_ns"] > 0