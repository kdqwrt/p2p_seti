from dataclasses import replace

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.protocol.contact import Contact
from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.tunnel.models import TunnelRoute, TunnelState

from p2p.tunnel.route_selector import SelectedRoute

from p2p.tunnel.build_proof import (
    build_digest,
    create_confirmation,
    verify_confirmations,
)

from p2p.tunnel.build_request import (
    BuildRequestError,
    BuildReplayGuard,
    create_build_request,
    verify_build_request,
)

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)


NOW = 1796000000.123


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

    return identities, selected


@pytest.fixture
def build(network):
    identities, selected = network

    tunnel, payload = create_build_request(
        identities[0],
        selected,
        now=NOW,
    )

    return identities, selected, tunnel, payload


def verify_at(
    build,
    *,
    index=1,
    payload=None,
    now=NOW,
    **kwargs,
):
    identities, _, _, original = build

    if payload is None:
        payload = dict(original)
        payload["hop_index"] = index

    return verify_build_request(
        payload,
        local_node_id=identities[index].node_id,
        peer_node_id=identities[index - 1].node_id,
        now=now,
        **kwargs,
    )


def test_create_build_request(build):
    _, _, tunnel, payload = build

    assert tunnel.state == TunnelState.BUILDING
    assert payload["tunnel_id"] == tunnel.tunnel_id
    assert payload["hop_index"] == 1
    assert len(payload["source_signature"]) == 64


def test_creation_timestamp(build):
    _, _, tunnel, payload = build

    assert payload["created_at_ms"] == round(NOW * 1000)

    assert round(
        tunnel.created_at * 1000
    ) == payload["created_at_ms"]


def test_only_source_can_create(network):
    identities, selected = network

    with pytest.raises(BuildRequestError):
        create_build_request(
            identities[1],
            selected,
            now=NOW,
        )


@pytest.mark.parametrize("index", [1, 2, 3, 4])
def test_valid_build_at_each_hop(build, index):
    verified = verify_at(build, index=index)

    assert verified.hop_index == index

    assert verified.local_contact.node_id == (
        build[0][index].node_id
    )


def test_first_relay(build):
    verified = verify_at(build)

    assert verified.previous_contact == (
        build[1].source
    )

    assert verified.next_contact == (
        build[1].contacts[2]
    )

    assert not verified.is_destination


def test_destination(build):
    verified = verify_at(build, index=4)

    assert verified.is_destination
    assert verified.next_contact is None


def test_destination_cannot_forward(build):
    verified = verify_at(build, index=4)

    with pytest.raises(BuildRequestError):
        verified.forward_payload()


def test_forward_changes_only_hop_index(build):
    verified = verify_at(build)

    forwarded = verified.forward_payload()

    expected = dict(build[3])
    expected["hop_index"] = 2

    assert forwarded == expected


def test_complete_build_chain(build):
    identities, selected, tunnel, payload = build

    current = payload
    confirmations = []

    for index in range(1, 5):
        encoded = encode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            current,
        )

        decoded = decode_tunnel_message(
            MessageType.TUNNEL_BUILD,
            encoded,
        )

        verified = verify_at(
            build,
            index=index,
            payload=decoded,
        )

        confirmations.append(
            create_confirmation(
                identities[index],
                verified.tunnel,
                verified.selected,
            )
        )

        if not verified.is_destination:
            current = verified.forward_payload()

    confirmed = verify_confirmations(
        confirmations,
        tunnel,
        selected,
    )

    assert confirmed == tuple(
        identity.node_id
        for identity in identities[1:]
    )


def test_reject_modified_signature(build):
    payload = dict(build[3])

    signature = bytearray(
        payload["source_signature"]
    )

    signature[0] ^= 1

    payload["source_signature"] = bytes(signature)

    with pytest.raises(
        BuildRequestError,
        match="Invalid source signature",
    ):
        verify_at(build, payload=payload)


@pytest.mark.parametrize(
    "field,value",
    [
        ("tunnel_id", b"X" * 16),
        ("ttl_seconds", 299),
        ("created_at_ms", round(NOW * 1000) - 1),
    ],
)
def test_reject_modified_signed_fields(
    build,
    field,
    value,
):
    payload = dict(build[3])
    payload[field] = value

    with pytest.raises(
        BuildRequestError,
        match="Invalid source signature",
    ):
        verify_at(build, payload=payload)


def test_reject_modified_endpoint(build):
    payload = dict(build[3])
    contacts = list(payload["route"])

    contacts[2] = replace(
        contacts[2],
        port=9999,
    )

    payload["route"] = contacts

    with pytest.raises(
        BuildRequestError,
        match="Invalid source signature",
    ):
        verify_at(build, payload=payload)


def test_reject_wrong_previous_hop(build):
    identities, _, _, payload = build

    with pytest.raises(
        BuildRequestError,
        match="Unexpected previous hop",
    ):
        verify_build_request(
            payload,
            local_node_id=identities[1].node_id,
            peer_node_id=identities[3].node_id,
            now=NOW,
        )


def test_reject_wrong_destination(build):
    identities, _, _, payload = build

    with pytest.raises(
        BuildRequestError,
        match="another node",
    ):
        verify_build_request(
            payload,
            local_node_id=identities[2].node_id,
            peer_node_id=identities[0].node_id,
            now=NOW,
        )


def test_reject_expired_build(build):
    with pytest.raises(
        BuildRequestError,
        match="expired",
    ):
        verify_at(
            build,
            now=NOW + 301,
        )


def test_reject_future_build(build):
    with pytest.raises(
        BuildRequestError,
        match="future",
    ):
        verify_at(
            build,
            now=NOW - 6,
        )


def test_accept_small_clock_difference(build):
    verified = verify_at(
        build,
        now=NOW - 2,
    )

    assert verified.hop_index == 1


def test_reject_ttl_above_local_limit(build):
    with pytest.raises(
        BuildRequestError,
        match="TTL exceeds",
    ):
        verify_at(
            build,
            max_ttl_seconds=100,
        )


def test_reject_invalid_max_hops(build):
    with pytest.raises(
        BuildRequestError,
        match="max_hops",
    ):
        verify_at(
            build,
            max_hops=3,
        )


def test_reject_duplicate_endpoints(build):
    payload = dict(build[3])
    contacts = list(payload["route"])

    contacts[2] = replace(
        contacts[2],
        host=contacts[1].host,
        port=contacts[1].port,
    )

    payload["route"] = contacts

    with pytest.raises(
        BuildRequestError,
        match="Duplicate route endpoints",
    ):
        verify_at(build, payload=payload)


def test_reject_missing_signature(build):
    payload = dict(build[3])
    del payload["source_signature"]

    with pytest.raises(PayloadError):
        verify_at(build, payload=payload)


def test_reject_invalid_timestamp_range(build):
    payload = dict(build[3])
    payload["created_at_ms"] = 0xFFFFFFFFFFFFFFFF

    with pytest.raises(
        BuildRequestError,
        match="timestamp",
    ):
        verify_at(build, payload=payload)


@pytest.mark.parametrize(
    "milliseconds",
    [1, 7, 123, 249, 511, 999],
)
def test_timestamp_roundtrip_precision(
    network,
    milliseconds,
):
    identities, selected = network

    timestamp_ms = (
        1796000000000 + milliseconds
    )

    now = timestamp_ms / 1000

    tunnel, payload = create_build_request(
        identities[0],
        selected,
        now=now,
    )

    verified = verify_build_request(
        payload,
        local_node_id=identities[1].node_id,
        peer_node_id=identities[0].node_id,
        now=now,
    )

    assert verified.created_at_ms == timestamp_ms

    assert build_digest(
        tunnel,
        selected,
    ) == build_digest(
        verified.tunnel,
        verified.selected,
    )


def test_replay_guard_accepts_first_request(build):
    guard = BuildReplayGuard()

    verified = verify_at(build)

    guard.accept(verified, now=NOW)

    assert len(guard) == 1


def test_replay_guard_rejects_duplicate(build):
    guard = BuildReplayGuard()

    verified = verify_at(build)

    guard.accept(verified, now=NOW)

    with pytest.raises(
        BuildRequestError,
        match="Duplicate BUILD",
    ):
        guard.accept(verified, now=NOW + 1)


def test_replay_guard_cleanup(build):
    guard = BuildReplayGuard()

    guard.accept(
        verify_at(build),
        now=NOW,
    )

    assert guard.cleanup(NOW + 301) == 1
    assert len(guard) == 0


def test_replay_guard_rejects_expired(build):
    guard = BuildReplayGuard()

    verified = verify_at(build)

    with pytest.raises(
        BuildRequestError,
        match="expired",
    ):
        guard.accept(
            verified,
            now=NOW + 301,
        )


def test_replay_guard_capacity(build):
    identities, selected, _, _ = build

    guard = BuildReplayGuard(max_entries=1)

    guard.accept(
        verify_at(build),
        now=NOW,
    )

    _, payload = create_build_request(
        identities[0],
        selected,
        now=NOW,
    )

    second = verify_at(
        build,
        payload=payload,
    )

    with pytest.raises(
        BuildRequestError,
        match="capacity",
    ):
        guard.accept(second, now=NOW)


@pytest.mark.parametrize(
    "capacity",
    [0, -1, True, 1.5],
)
def test_invalid_replay_guard_capacity(capacity):
    with pytest.raises(ValueError):
        BuildReplayGuard(
            max_entries=capacity,
        )
