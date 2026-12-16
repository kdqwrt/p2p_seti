"""Sprint 7: relay profile unit tests."""

import time

import pytest

from p2p.identity.identity import calculate_node_id
from p2p.protocol.contact import Contact

from p2p.tunnel.relay_profiles import (
    RelayProfile,
    RelayProfileStore,
    get_subnet,
)


def make_contact(
    number=1,
    host="192.168.1.10",
    port=9101,
):

    public_key = bytes([number]) * 32

    return Contact(
        node_id=calculate_node_id(public_key),
        identity_algorithm="ed25519",
        identity_public_key=public_key,
        host=host,
        port=port,
    )


@pytest.fixture
def profile():

    return RelayProfile(
        node_id=b"\x01" * 32,
        host="192.168.1.10",
        port=9101,
    )


def test_initial_profile(profile):

    assert profile.observations == 0

    assert profile.successes == 0

    assert profile.failures == 0

    assert profile.success_rate is None

    assert profile.success_ema is None

    assert profile.latency_ema_ms is None

    assert profile.consecutive_failures == 0


def test_first_success(profile):

    profile.observe(
        successful=True,
        latency_ms=100,
    )

    assert profile.successes == 1

    assert profile.success_ema == 1.0

    assert profile.latency_ema_ms == 100

    assert profile.consecutive_failures == 0

    assert profile.observations == 1


def test_first_failure(profile):

    profile.observe(
        successful=False,
    )

    assert profile.failures == 1

    assert profile.success_ema == 0.0

    assert profile.latency_ema_ms is None

    assert profile.consecutive_failures == 1


def test_latency_ema(profile):

    profile.observe(
        successful=True,
        latency_ms=100,
    )

    profile.observe(
        successful=True,
        latency_ms=200,
    )

    assert profile.latency_ema_ms == pytest.approx(
        120
    )

    profile.observe(
        successful=True,
        latency_ms=50,
    )

    assert profile.latency_ema_ms == pytest.approx(
        106
    )


def test_success_ema(profile):

    profile.observe(
        successful=True,
        latency_ms=100,
    )

    profile.observe(successful=False)

    assert profile.success_ema == pytest.approx(
        0.8
    )

    profile.observe(successful=False)

    assert profile.success_ema == pytest.approx(
        0.64
    )

    profile.observe(
        successful=True,
        latency_ms=100,
    )

    assert profile.success_ema == pytest.approx(
        0.712
    )


def test_failed_probe_preserves_latency(profile):

    profile.observe(
        successful=True,
        latency_ms=120,
    )

    profile.observe(successful=False)

    assert profile.latency_ema_ms == 120


def test_consecutive_failures(profile):

    for _ in range(3):

        profile.observe(successful=False)

    assert profile.consecutive_failures == 3

    profile.observe(
        successful=True,
        latency_ms=50,
    )

    assert profile.consecutive_failures == 0

    assert profile.failures == 3

    assert profile.successes == 1


def test_success_rate(profile):

    profile.observe(
        successful=True,
        latency_ms=50,
    )

    profile.observe(successful=False)

    profile.observe(
        successful=True,
        latency_ms=80,
    )

    assert profile.success_rate == pytest.approx(
        2 / 3
    )


def test_last_observation(profile):

    before = time.time_ns()

    profile.observe(
        successful=True,
        latency_ms=100,
    )

    after = time.time_ns()

    assert (
        before
        <= profile.last_observed_ns
        <= after
    )

    assert (
        profile.last_observed_monotonic
        is not None
    )


@pytest.mark.parametrize(
    "host,expected",
    [
        ("192.168.1.17", "192.168.1.0/24"),
        ("192.168.2.99", "192.168.2.0/24"),
        ("10.0.0.12", "10.0.0.0/24"),
        ("127.0.0.1", "127.0.0.0/24"),
        ("2001:db8::1", "2001:db8::/64"),
        ("::ffff:192.168.1.5", "192.168.1.0/24"),
        ("localhost", None),
        ("invalid-host", None),
    ],
)
def test_subnet(host, expected):

    assert get_subnet(host) == expected


@pytest.mark.parametrize(
    "latency",
    [
        -1,
        float("nan"),
        float("inf"),
        None,
        True,
        "100",
    ],
)
def test_invalid_latency(profile, latency):

    with pytest.raises(ValueError):

        profile.observe(
            successful=True,
            latency_ms=latency,
        )

    assert profile.observations == 0


@pytest.mark.parametrize(
    "alpha",
    [
        0,
        -0.1,
        1.1,
        float("nan"),
        float("inf"),
        True,
        "0.2",
        None,
    ],
)
def test_invalid_alpha(alpha):

    with pytest.raises(ValueError):

        RelayProfileStore(alpha=alpha)


def test_failed_observation_with_latency(profile):

    with pytest.raises(ValueError):

        profile.observe(
            successful=False,
            latency_ms=100,
        )

    assert profile.observations == 0


def test_invalid_observation_status(profile):

    with pytest.raises(ValueError):

        profile.observe(
            successful=1,
            latency_ms=100,
        )

    assert profile.observations == 0


def test_store_observation():

    store = RelayProfileStore()

    contact = make_contact()

    result = store.observe(
        contact,
        successful=True,
        latency_ms=100,
    )

    assert len(store) == 1

    assert store.get(contact.node_id) is result

    assert result.successes == 1


def test_store_updates_existing_profile():

    store = RelayProfileStore()

    contact = make_contact()

    first = store.observe(
        contact,
        successful=True,
        latency_ms=100,
    )

    second = store.observe(
        contact,
        successful=False,
    )

    assert first is second

    assert len(store) == 1

    assert first.observations == 2


def test_independent_profiles():

    store = RelayProfileStore()

    contact_a = make_contact(1)

    contact_b = make_contact(2)

    store.observe(
        contact_a,
        successful=True,
        latency_ms=100,
    )

    store.observe(
        contact_b,
        successful=False,
    )

    assert len(store) == 2

    assert store.get(
        contact_a.node_id
    ).successes == 1

    assert store.get(
        contact_b.node_id
    ).failures == 1


def test_address_update():

    store = RelayProfileStore()

    contact_a = make_contact(
        1,
        "192.168.1.10",
    )

    contact_b = make_contact(
        1,
        "192.168.2.20",
    )

    store.observe(
        contact_a,
        successful=True,
        latency_ms=100,
    )

    profile = store.observe(
        contact_b,
        successful=True,
        latency_ms=150,
    )

    assert len(store) == 1

    assert profile.host == "192.168.2.20"

    assert profile.subnet == "192.168.2.0/24"

    assert profile.observations == 2


def test_profile_limit():

    store = RelayProfileStore(
        max_profiles=2,
    )

    for number in (1, 2, 3):

        store.observe(
            make_contact(number),
            successful=True,
            latency_ms=100,
        )

    assert len(store) == 2

    assert store.get(
        make_contact(1).node_id
    ) is None

    assert store.get(
        make_contact(3).node_id
    ) is not None


def test_expired_profile_cleanup():

    store = RelayProfileStore(
        ttl_seconds=60,
    )

    contact = make_contact()

    profile = store.observe(
        contact,
        successful=True,
        latency_ms=100,
    )

    removed = store.cleanup_expired(
        now=profile.last_observed_monotonic + 61,
    )

    assert removed == 1

    assert len(store) == 0


def test_profile_snapshot():

    store = RelayProfileStore()

    contact = make_contact()

    store.observe(
        contact,
        successful=True,
        latency_ms=100,
    )

    snapshot = store.snapshot()

    assert len(snapshot) == 1

    assert snapshot[0]["node_id"] == (
        contact.node_id.hex()
    )

    assert snapshot[0]["successes"] == 1

    assert snapshot[0]["success_ema"] == 1.0

    assert snapshot[0]["latency_ema_ms"] == 100


def test_invalid_sample_does_not_evict_profile():

    store = RelayProfileStore(
        max_profiles=1,
    )

    first = make_contact(1)

    store.observe(
        first,
        successful=True,
        latency_ms=100,
    )

    with pytest.raises(ValueError):

        store.observe(
            make_contact(2),
            successful=True,
            latency_ms=-1,
        )

    assert len(store) == 1

    assert store.get(first.node_id) is not None