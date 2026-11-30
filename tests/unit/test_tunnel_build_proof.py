
from dataclasses import replace

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.protocol.contact import Contact

from p2p.tunnel.models import Tunnel, TunnelRoute
from p2p.tunnel.route_selector import SelectedRoute

from p2p.tunnel.build_proof import (
    BuildProofError,
    build_digest,
    create_confirmation,
    verify_confirmation,
    verify_confirmations,
)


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

    tunnel = Tunnel(route=route)

    return identities, selected, tunnel


def make_confirmations(network):
    identities, selected, tunnel = network

    return [
        create_confirmation(
            identity,
            tunnel,
            selected,
        )
        for identity in identities[1:]
    ]


def test_build_digest_size(network):
    _, selected, tunnel = network

    assert len(
        build_digest(tunnel, selected)
    ) == 32


def test_build_digest_is_deterministic(network):
    _, selected, tunnel = network

    assert (
        build_digest(tunnel, selected)
        == build_digest(tunnel, selected)
    )


@pytest.mark.parametrize("index", range(5))
def test_valid_confirmation(network, index):
    identities, selected, tunnel = network

    proof = create_confirmation(
        identities[index],
        tunnel,
        selected,
    )

    assert verify_confirmation(
        proof,
        tunnel,
        selected,
    ) == identities[index].node_id


def test_complete_confirmation_chain(network):
    identities, selected, tunnel = network

    confirmed = verify_confirmations(
        make_confirmations(network),
        tunnel,
        selected,
    )

    assert confirmed == tuple(
        identity.node_id
        for identity in identities[1:]
    )


def test_partial_suffix_confirmation(network):
    identities, selected, tunnel = network

    confirmations = make_confirmations(network)[2:]

    confirmed = verify_confirmations(
        confirmations,
        tunnel,
        selected,
        first_hop=3,
    )

    assert confirmed == tuple(
        identity.node_id
        for identity in identities[3:]
    )


def test_missing_confirmation(network):
    _, selected, tunnel = network

    confirmations = make_confirmations(network)[:-1]

    with pytest.raises(BuildProofError):
        verify_confirmations(
            confirmations,
            tunnel,
            selected,
        )


def test_duplicate_confirmation(network):
    _, selected, tunnel = network

    confirmations = make_confirmations(network)
    confirmations[1] = confirmations[0]

    with pytest.raises(BuildProofError):
        verify_confirmations(
            confirmations,
            tunnel,
            selected,
        )


def test_wrong_confirmation_order(network):
    _, selected, tunnel = network

    confirmations = make_confirmations(network)
    confirmations.reverse()

    with pytest.raises(BuildProofError):
        verify_confirmations(
            confirmations,
            tunnel,
            selected,
        )


def test_modified_signature(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]

    signature = bytearray(proof["signature"])
    signature[0] ^= 1

    proof["signature"] = bytes(signature)

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            selected,
        )


def test_wrong_node_id(network):
    identities, selected, tunnel = network

    proof = make_confirmations(network)[0]
    proof["node_id"] = identities[2].node_id

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            selected,
        )


def test_wrong_hop_index(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]
    proof["hop_index"] = 2

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            selected,
        )


def test_confirmation_from_another_tunnel(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]

    other = Tunnel(route=tunnel.route)

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            other,
            selected,
        )


def test_modified_ttl(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]

    modified = replace(
        tunnel,
        ttl_seconds=tunnel.ttl_seconds + 1,
    )

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            modified,
            selected,
        )


def test_modified_creation_time(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]

    modified = replace(
        tunnel,
        created_at=tunnel.created_at + 1,
    )

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            modified,
            selected,
        )


def test_modified_contact_endpoint(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]

    contacts = list(selected.contacts)

    contacts[2] = replace(
        contacts[2],
        port=9999,
    )

    modified = SelectedRoute(
        route=selected.route,
        contacts=tuple(contacts),
    )

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            modified,
        )


def test_external_identity_cannot_confirm(network):
    _, selected, tunnel = network

    outsider = NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )

    with pytest.raises(BuildProofError):
        create_confirmation(
            outsider,
            tunnel,
            selected,
        )


@pytest.mark.parametrize(
    "signature",
    [b"", b"x" * 63, b"x" * 65, "invalid"],
)
def test_invalid_signature_format(network, signature):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]
    proof["signature"] = signature

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            selected,
        )


@pytest.mark.parametrize(
    "hop_index",
    [-1, 5, True, "1"],
)
def test_invalid_hop_index(network, hop_index):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]
    proof["hop_index"] = hop_index

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            selected,
        )


def test_missing_confirmation_field(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]
    del proof["signature"]

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            selected,
        )


def test_extra_confirmation_field(network):
    _, selected, tunnel = network

    proof = make_confirmations(network)[0]
    proof["extra"] = True

    with pytest.raises(BuildProofError):
        verify_confirmation(
            proof,
            tunnel,
            selected,
        )
