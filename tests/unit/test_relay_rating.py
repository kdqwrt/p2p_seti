
import pytest

from p2p.tunnel.relay_profiles import (
    RelayProfile,
)

from p2p.tunnel.relay_rating import (
    calculate_relay_rating,
    describe_relay_rating,
)


def make_profile(
    success_ema=0.9,
    latency_ema_ms=50.0,
    consecutive_failures=0,
):

    return RelayProfile(
        node_id=b"\x01" * 32,
        host="192.168.1.10",
        port=9101,

        success_ema=success_ema,

        latency_ema_ms=latency_ema_ms,

        consecutive_failures=(
            consecutive_failures
        ),
    )


def test_unknown_profile():

    assert calculate_relay_rating(
        None
    ) == pytest.approx(0.6)


def test_empty_profile():

    profile = make_profile(
        success_ema=None,
        latency_ema_ms=None,
    )

    assert calculate_relay_rating(
        profile
    ) == pytest.approx(0.6)


def test_perfect_profile():

    profile = make_profile(
        success_ema=1.0,
        latency_ema_ms=0.0,
        consecutive_failures=0,
    )

    assert calculate_relay_rating(
        profile
    ) == pytest.approx(1.0)


@pytest.mark.parametrize(
    "success,latency,failures,expected",
    [
        (0.98, 20, 0, 0.94),
        (0.90, 50, 0, 0.85),
        (0.80, 100, 1, 0.65),
        (0.50, 200, 3, 0.40),
    ],
)
def test_reference_ratings(
    success,
    latency,
    failures,
    expected,
):

    profile = make_profile(
        success,
        latency,
        failures,
    )

    assert calculate_relay_rating(
        profile
    ) == pytest.approx(expected)


def test_success_improves_rating():

    weak = make_profile(
        success_ema=0.5,
    )

    strong = make_profile(
        success_ema=0.95,
    )

    assert (
        calculate_relay_rating(strong)
        > calculate_relay_rating(weak)
    )


def test_latency_reduces_rating():

    fast = make_profile(
        latency_ema_ms=20,
    )

    slow = make_profile(
        latency_ema_ms=500,
    )

    assert (
        calculate_relay_rating(fast)
        > calculate_relay_rating(slow)
    )


def test_consecutive_failures_reduce_rating():

    reliable = make_profile(
        consecutive_failures=0,
    )

    unreliable = make_profile(
        consecutive_failures=5,
    )

    assert (
        calculate_relay_rating(reliable)
        > calculate_relay_rating(unreliable)
    )


def test_failed_observation_reduces_rating():

    profile = RelayProfile(
        node_id=b"\x02" * 32,
        host="192.168.1.20",
        port=9102,
    )

    profile.observe(
        successful=True,
        latency_ms=50,
    )

    before = calculate_relay_rating(
        profile
    )

    profile.observe(
        successful=False,
    )

    after = calculate_relay_rating(
        profile
    )

    assert after < before


def test_recovery_improves_rating():

    profile = RelayProfile(
        node_id=b"\x03" * 32,
        host="192.168.1.30",
        port=9103,
    )

    profile.observe(
        successful=True,
        latency_ms=50,
    )

    profile.observe(
        successful=False,
    )

    before = calculate_relay_rating(
        profile
    )

    profile.observe(
        successful=True,
        latency_ms=50,
    )

    after = calculate_relay_rating(
        profile
    )

    assert after > before


def test_rating_is_bounded():

    for success in (
        0.0,
        0.25,
        0.5,
        0.75,
        1.0,
    ):

        for latency in (
            0,
            1,
            100,
            1000,
            100000,
        ):

            for failures in (
                0,
                1,
                10,
                100,
            ):

                profile = make_profile(
                    success,
                    latency,
                    failures,
                )

                rating = (
                    calculate_relay_rating(
                        profile
                    )
                )

                assert 0 <= rating <= 1


@pytest.mark.parametrize(
    "success",
    [
        -0.1,
        1.1,
        float("nan"),
        float("inf"),
    ],
)
def test_invalid_success_ema(success):

    profile = make_profile(
        success_ema=success,
    )

    with pytest.raises(ValueError):

        calculate_relay_rating(
            profile
        )


@pytest.mark.parametrize(
    "latency",
    [
        -1,
        float("nan"),
        float("inf"),
    ],
)
def test_invalid_latency_ema(latency):

    profile = make_profile(
        latency_ema_ms=latency,
    )

    with pytest.raises(ValueError):

        calculate_relay_rating(
            profile
        )


@pytest.mark.parametrize(
    "failures",
    [
        -1,
        True,
        1.5,
        "3",
    ],
)
def test_invalid_failure_count(failures):

    profile = make_profile(
        consecutive_failures=failures,
    )

    with pytest.raises(ValueError):

        calculate_relay_rating(
            profile
        )


def test_invalid_profile_type():

    with pytest.raises(TypeError):

        calculate_relay_rating(
            "invalid"
        )


def test_rating_does_not_modify_profile():

    profile = make_profile()

    before = profile.to_dict()

    calculate_relay_rating(
        profile
    )

    assert profile.to_dict() == before


def test_rating_description():

    profile = make_profile()

    result = describe_relay_rating(
        profile
    )

    assert result["node_id"] == (
        profile.node_id.hex()
    )

    assert result["rating"] == (
        pytest.approx(0.85)
    )

    assert result["subnet"] == (
        "192.168.1.0/24"
    )

    assert result["success_ema"] == 0.9

    assert result["latency_ema_ms"] == 50.0


def test_rating_candidate_order():

    profiles = [
        make_profile(0.50, 200, 3),
        make_profile(0.98, 20, 0),
        make_profile(0.80, 100, 1),
        make_profile(0.90, 50, 0),
    ]

    ordered = sorted(
        profiles,

        key=calculate_relay_rating,

        reverse=True,
    )

    ratings = [
        calculate_relay_rating(profile)

        for profile in ordered
    ]

    assert ratings == pytest.approx(
        [0.94, 0.85, 0.65, 0.40]
    )