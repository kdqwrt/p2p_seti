"""Sprint 7: relay profiles based on actual AKE probes."""

import asyncio

from unittest.mock import AsyncMock

import pytest

from test_file_network_ake import file_nodes


pytestmark = pytest.mark.asyncio


async def test_real_successful_relay_probe(
    file_nodes,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    assert source.get_relay_profiles() == []

    successful = await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    assert successful is True

    profile = source.relay_profiles.get(
        candidate.identity.node_id
    )

    assert profile is not None

    assert profile.successes == 1

    assert profile.failures == 0

    assert profile.success_ema == 1.0

    assert profile.latency_ema_ms is not None

    assert profile.latency_ema_ms >= 0

    assert profile.consecutive_failures == 0

    assert profile.last_observed_ns is not None

    assert profile.subnet == "127.0.0.0/24"


async def test_real_repeated_relay_probes(
    file_nodes,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    for _ in range(3):

        successful = (
            await source._verify_tunnel_candidate(
                candidate.local_contact
            )
        )

        assert successful

    profile = source.relay_profiles.get(
        candidate.identity.node_id
    )

    assert profile.observations == 3

    assert profile.successes == 3

    assert profile.failures == 0

    assert profile.success_ema == 1.0

    assert profile.consecutive_failures == 0


async def test_real_relay_failure(
    file_nodes,
):

    source = file_nodes[0]

    candidate = file_nodes[2]

    successful = await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    assert successful

    profile = source.relay_profiles.get(
        candidate.identity.node_id
    )

    previous_latency = profile.latency_ema_ms

    await candidate.server.stop()

    # Confirm that the TCP listener is unavailable.
    with pytest.raises(OSError):

        await asyncio.wait_for(
            asyncio.open_connection(
                candidate.local_contact.host,
                candidate.local_contact.port,
            ),
            timeout=3,
        )

    for _ in range(2):

        successful = (
            await source._verify_tunnel_candidate(
                candidate.local_contact
            )
        )

        assert successful is False

    profile = source.relay_profiles.get(
        candidate.identity.node_id
    )

    assert profile.successes == 1

    assert profile.failures == 2

    assert profile.observations == 3

    assert profile.consecutive_failures == 2

    assert profile.success_ema == pytest.approx(
        0.64
    )

    assert profile.latency_ema_ms == previous_latency

    print(
        "\nSPRINT7 RELAY PROFILE"
        f"\nNodeID: {profile.node_id.hex()}"
        f"\nSuccesses: {profile.successes}"
        f"\nFailures: {profile.failures}"
        f"\nSuccess EMA: {profile.success_ema:.6f}"
        f"\nLatency EMA ms: {profile.latency_ema_ms:.6f}"
        f"\nConsecutive failures: "
        f"{profile.consecutive_failures}"
        f"\nSubnet: {profile.subnet}"
    )


async def test_independent_relay_observations(
    file_nodes,
):

    source = file_nodes[0]

    first = file_nodes[1]

    second = file_nodes[2]

    assert await source._verify_tunnel_candidate(
        first.local_contact
    )

    assert await source._verify_tunnel_candidate(
        second.local_contact
    )

    assert await source._verify_tunnel_candidate(
        second.local_contact
    )

    first_profile = source.relay_profiles.get(
        first.identity.node_id
    )

    second_profile = source.relay_profiles.get(
        second.identity.node_id
    )

    assert first_profile.observations == 1

    assert second_profile.observations == 2

    assert len(source.relay_profiles) == 2


async def test_profiles_are_local(
    file_nodes,
):

    first_observer = file_nodes[0]

    second_observer = file_nodes[4]

    candidate = file_nodes[1]

    assert await first_observer._verify_tunnel_candidate(
        candidate.local_contact
    )

    assert first_observer.relay_profiles.get(
        candidate.identity.node_id
    ) is not None

    assert second_observer.relay_profiles.get(
        candidate.identity.node_id
    ) is None


async def test_cancelled_probe_not_counted(
    file_nodes,
    monkeypatch,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    monkeypatch.setattr(
        source,
        "ping",
        AsyncMock(
            side_effect=asyncio.CancelledError
        ),
    )

    with pytest.raises(asyncio.CancelledError):

        await source._verify_tunnel_candidate(
            candidate.local_contact
        )

    assert source.relay_profiles.get(
        candidate.identity.node_id
    ) is None


async def test_relay_profile_recovery(
    file_nodes,
    monkeypatch,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    probe = AsyncMock(
        side_effect=[
            100.0,
            OSError("Temporary failure"),
            150.0,
        ]
    )

    monkeypatch.setattr(
        source,
        "ping",
        probe,
    )

    assert await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    assert not await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    assert await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    profile = source.relay_profiles.get(
        candidate.identity.node_id
    )

    assert profile.successes == 2

    assert profile.failures == 1

    assert profile.consecutive_failures == 0

    assert profile.success_ema == pytest.approx(
        0.84
    )

    assert profile.latency_ema_ms == pytest.approx(
        110.0
    )


async def test_relay_profiles_snapshot(
    file_nodes,
):

    source = file_nodes[0]

    candidate = file_nodes[1]

    assert await source._verify_tunnel_candidate(
        candidate.local_contact
    )

    snapshot = source.get_relay_profiles()

    assert len(snapshot) == 1

    item = snapshot[0]

    assert item["node_id"] == (
        candidate.identity.node_id.hex()
    )

    assert item["successes"] == 1

    assert item["failures"] == 0

    assert item["success_ema"] == 1.0

    assert item["subnet"] == "127.0.0.0/24"

    assert item["last_observed_ns"] is not None