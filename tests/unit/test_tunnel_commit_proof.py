import time

from copy import deepcopy
from dataclasses import replace

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity
from p2p.protocol.contact import Contact

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
)

from p2p.tunnel.route_selector import SelectedRoute

from p2p.tunnel.build_proof import (
    create_confirmation,
)

from p2p.tunnel.commit_proof import (
    CommitProofError,
    create_commit_request,
    verify_commit_request,
    forward_commit_request,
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

    confirmations = [
        create_confirmation(
            identity,
            tunnel,
            selected,
        )
        for identity in identities[1:]
    ]

    payload = create_commit_request(
        identities[0],
        tunnel,
        selected,
        confirmations,
    )

    return {
        "identities": identities,
        "contacts": contacts,
        "selected": selected,
        "tunnel": tunnel,
        "confirmations": confirmations,
        "payload": payload,
    }


def verify_at(
    network,
    index=1,
    payload=None,
    tunnel=None,
    selected=None,
):
    if payload is None:
        payload = deepcopy(network["payload"])
        payload["hop_index"] = index

    if tunnel is None:
        tunnel = network["tunnel"]

    if selected is None:
        selected = network["selected"]

    return verify_commit_request(
        payload,
        tunnel,
        selected,
        local_node_id=network["identities"][index].node_id,
        peer_node_id=network["identities"][index - 1].node_id,
    )


def test_create_commit_request(network):
    payload = network["payload"]

    assert payload["tunnel_id"] == network["tunnel"].tunnel_id
    assert payload["hop_index"] == 1
    assert len(payload["confirmations"]) == 4
    assert len(payload["source_signature"]) == 64


@pytest.mark.parametrize("index", [1, 2, 3, 4])
def test_valid_commit_at_each_hop(network, index):
    confirmed = verify_at(network, index)

    assert confirmed == tuple(
        identity.node_id
        for identity in network["identities"][1:]
    )


@pytest.mark.parametrize("index", [1, 2, 3, 4])
def test_only_source_can_create_commit(network, index):
    with pytest.raises(
        CommitProofError,
        match="Only source",
    ):
        create_commit_request(
            network["identities"][index],
            network["tunnel"],
            network["selected"],
            network["confirmations"],
        )


def test_reject_forged_source_signature(network):
    payload = deepcopy(network["payload"])
    payload["source_signature"] = b"x" * 64

    with pytest.raises(
        CommitProofError,
        match="source signature",
    ):
        verify_at(network, payload=payload)


def test_build_signature_cannot_authorize_commit(network):
    payload = deepcopy(network["payload"])

    build_confirmation = create_confirmation(
        network["identities"][0],
        network["tunnel"],
        network["selected"],
    )

    payload["source_signature"] = (
        build_confirmation["signature"]
    )

    with pytest.raises(
        CommitProofError,
        match="source signature",
    ):
        verify_at(network, payload=payload)


def test_reject_modified_tunnel_id(network):
    payload = deepcopy(network["payload"])
    payload["tunnel_id"] = b"x" * 16

    with pytest.raises(
        CommitProofError,
        match="TunnelID",
    ):
        verify_at(network, payload=payload)


def test_reject_modified_ttl(network):
    tunnel = replace(
        network["tunnel"],
        ttl_seconds=299,
    )

    with pytest.raises(CommitProofError):
        verify_at(network, tunnel=tunnel)


def test_reject_modified_creation_time(network):
    tunnel = replace(
        network["tunnel"],
        created_at=network["tunnel"].created_at - 1,
    )

    with pytest.raises(CommitProofError):
        verify_at(network, tunnel=tunnel)


def test_reject_modified_endpoint(network):
    contacts = list(network["contacts"])

    contacts[2] = replace(
        contacts[2],
        port=9999,
    )

    selected = SelectedRoute(
        route=network["tunnel"].route,
        contacts=tuple(contacts),
    )

    with pytest.raises(CommitProofError):
        verify_at(network, selected=selected)


@pytest.mark.parametrize("index", [0, 1, 2, 3])
def test_reject_forged_confirmation(network, index):
    payload = deepcopy(network["payload"])

    payload["confirmations"][index]["signature"] = (
        b"x" * 64
    )

    with pytest.raises(CommitProofError):
        verify_at(network, payload=payload)


def test_reject_incomplete_confirmation_chain(network):
    payload = deepcopy(network["payload"])
    payload["confirmations"].pop()

    with pytest.raises(CommitProofError):
        verify_at(network, payload=payload)


def test_reject_reordered_confirmations(network):
    payload = deepcopy(network["payload"])
    payload["confirmations"].reverse()

    with pytest.raises(CommitProofError):
        verify_at(network, payload=payload)


def test_reject_wrong_previous_hop(network):
    with pytest.raises(
        CommitProofError,
        match="previous hop",
    ):
        verify_commit_request(
            network["payload"],
            network["tunnel"],
            network["selected"],
            local_node_id=network["identities"][1].node_id,
            peer_node_id=network["identities"][3].node_id,
        )


def test_reject_wrong_recipient(network):
    with pytest.raises(
        CommitProofError,
        match="recipient",
    ):
        verify_commit_request(
            network["payload"],
            network["tunnel"],
            network["selected"],
            local_node_id=network["identities"][2].node_id,
            peer_node_id=network["identities"][0].node_id,
        )


def test_reject_expired_tunnel(network):
    tunnel = replace(
        network["tunnel"],
        created_at=time.time() - 1000,
    )

    with pytest.raises(
        CommitProofError,
        match="TTL expired",
    ):
        verify_at(network, tunnel=tunnel)


def test_cannot_create_commit_for_expired_tunnel(network):
    tunnel = replace(
        network["tunnel"],
        created_at=time.time() - 1000,
    )

    with pytest.raises(
        CommitProofError,
        match="TTL expired",
    ):
        create_commit_request(
            network["identities"][0],
            tunnel,
            network["selected"],
            network["confirmations"],
        )


def test_forward_changes_only_hop_index(network):
    original = deepcopy(network["payload"])

    forwarded = forward_commit_request(
        original,
        network["tunnel"],
        network["selected"],
        local_node_id=network["identities"][1].node_id,
        peer_node_id=network["identities"][0].node_id,
    )

    expected = deepcopy(original)
    expected["hop_index"] = 2

    assert forwarded == expected
    assert original["hop_index"] == 1


def test_complete_commit_chain(network):
    payload = deepcopy(network["payload"])

    for index in range(1, 5):
        confirmed = verify_at(
            network,
            index=index,
            payload=payload,
        )

        assert len(confirmed) == 4

        if index < 4:
            payload = forward_commit_request(
                payload,
                network["tunnel"],
                network["selected"],
                local_node_id=(
                    network["identities"][index].node_id
                ),
                peer_node_id=(
                    network["identities"][index - 1].node_id
                ),
            )

    assert payload["hop_index"] == 4


def test_destination_cannot_forward_commit(network):
    payload = deepcopy(network["payload"])
    payload["hop_index"] = 4

    with pytest.raises(
        CommitProofError,
        match="Destination cannot forward",
    ):
        forward_commit_request(
            payload,
            network["tunnel"],
            network["selected"],
            local_node_id=network["identities"][4].node_id,
            peer_node_id=network["identities"][3].node_id,
        )


def test_cannot_forward_invalid_commit(network):
    payload = deepcopy(network["payload"])
    payload["source_signature"] = b"x" * 64

    with pytest.raises(CommitProofError):
        forward_commit_request(
            payload,
            network["tunnel"],
            network["selected"],
            local_node_id=network["identities"][1].node_id,
            peer_node_id=network["identities"][0].node_id,
        )


def test_forwarded_confirmations_are_independent(network):
    payload = deepcopy(network["payload"])

    forwarded = forward_commit_request(
        payload,
        network["tunnel"],
        network["selected"],
        local_node_id=network["identities"][1].node_id,
        peer_node_id=network["identities"][0].node_id,
    )

    forwarded["confirmations"][0]["signature"] = (
        b"x" * 64
    )

    assert (
        payload["confirmations"][0]["signature"]
        != forwarded["confirmations"][0]["signature"]
    )


def test_reject_commit_without_source_signature(network):
    payload = deepcopy(network["payload"])
    del payload["source_signature"]

    with pytest.raises(
        CommitProofError,
        match="Invalid COMMIT payload",
    ):
        verify_at(network, payload=payload)
