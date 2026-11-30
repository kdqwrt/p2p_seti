
import secrets

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity

from p2p.tunnel.e2e import E2EError

from p2p.tunnel.e2e_handshake import (
    E2EHandshake,
    E2EHandshakeState,
    E2ESessionManager,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    decode_e2e_message,
    encode_e2e_message,
)

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
)

from p2p.tunnel.storage import TunnelStorage


def make_identity():

    return NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )


@pytest.fixture
def context():

    source = make_identity()
    destination = make_identity()

    tunnel_id = secrets.token_bytes(16)

    common = {
        "tunnel_id": tunnel_id,
        "source_node_id": source.node_id,
        "destination_node_id": destination.node_id,
    }

    sender = E2EHandshake(
        identity=source,
        peer_public_key=destination.public_key,
        **common,
    )

    receiver = E2EHandshake(
        identity=destination,
        peer_public_key=source.public_key,
        **common,
    )

    return sender, receiver


def establish(sender, receiver):

    hello = sender.start()

    response = receiver.handle(hello)

    finish = sender.handle(response)

    ready = receiver.handle(finish)

    result = sender.handle(ready)

    assert result is None

    assert sender.is_established
    assert receiver.is_established


def test_initial_state(context):

    sender, receiver = context

    assert sender.state == E2EHandshakeState.NEW
    assert receiver.state == E2EHandshakeState.NEW


def test_complete_handshake(context):

    sender, receiver = context

    establish(sender, receiver)

    assert (
        sender.state
        == E2EHandshakeState.ESTABLISHED
    )

    assert (
        receiver.state
        == E2EHandshakeState.ESTABLISHED
    )


def test_state_sequence(context):

    sender, receiver = context

    hello = sender.start()

    assert (
        sender.state
        == E2EHandshakeState.WAIT_RESPONSE
    )

    response = receiver.handle(hello)

    assert (
        receiver.state
        == E2EHandshakeState.WAIT_FINISH
    )

    finish = sender.handle(response)

    assert (
        sender.state
        == E2EHandshakeState.WAIT_READY
    )

    ready = receiver.handle(finish)

    assert receiver.is_established
    assert not sender.is_established

    sender.handle(ready)

    assert sender.is_established


def test_encryption_after_handshake(context):

    sender, receiver = context

    establish(sender, receiver)

    plaintext = b"SECRET_E2E_MESSAGE"

    packet = sender.session.encrypt(
        plaintext
    )

    assert plaintext not in packet

    assert (
        receiver.session.decrypt(packet)
        == plaintext
    )


def test_backward_encryption(context):

    sender, receiver = context

    establish(sender, receiver)

    plaintext = b"SECRET_RESPONSE"

    packet = receiver.session.encrypt(
        plaintext
    )

    assert (
        sender.session.decrypt(packet)
        == plaintext
    )


def test_session_unavailable_before_handshake(
    context,
):

    sender, receiver = context

    with pytest.raises(E2EError):

        _ = sender.session

    with pytest.raises(E2EError):

        _ = receiver.session


def test_destination_cannot_start(context):

    _, receiver = context

    with pytest.raises(E2EError):

        receiver.start()


def test_source_cannot_start_twice(context):

    sender, _ = context

    sender.start()

    with pytest.raises(E2EError):

        sender.start()


def test_repeated_hello_rejected(context):

    sender, receiver = context

    hello = sender.start()

    receiver.handle(hello)

    with pytest.raises(E2EError):

        receiver.handle(hello)

    assert (
        receiver.state
        == E2EHandshakeState.FAILED
    )


def test_repeated_response_rejected(context):

    sender, receiver = context

    hello = sender.start()

    response = receiver.handle(hello)

    sender.handle(response)

    with pytest.raises(E2EError):

        sender.handle(response)

    assert (
        sender.state
        == E2EHandshakeState.FAILED
    )


def test_repeated_finish_rejected(context):

    sender, receiver = context

    hello = sender.start()

    response = receiver.handle(hello)

    finish = sender.handle(response)

    receiver.handle(finish)

    with pytest.raises(E2EError):

        receiver.handle(finish)

    assert receiver.is_established


def test_repeated_ready_rejected(context):

    sender, receiver = context

    hello = sender.start()

    response = receiver.handle(hello)

    finish = sender.handle(response)

    ready = receiver.handle(finish)

    sender.handle(ready)

    with pytest.raises(E2EError):

        sender.handle(ready)

    assert sender.is_established


def test_timeout(context):

    sender, _ = context

    sender.start()

    assert sender.expire(
        sender.deadline
    )

    assert (
        sender.state
        == E2EHandshakeState.FAILED
    )

    with pytest.raises(E2EError):

        sender.start()


def test_established_session_not_handshake_expired(
    context,
):

    sender, receiver = context

    establish(sender, receiver)

    assert not sender.expire(
        sender.deadline + 100
    )

    assert sender.is_established


def test_close_session(context):

    sender, receiver = context

    establish(sender, receiver)

    session = sender.session

    sender.close()

    assert session.closed

    assert (
        sender.state
        == E2EHandshakeState.CLOSED
    )

    with pytest.raises(E2EError):

        _ = sender.session


def test_temporary_material_cleared(context):

    sender, receiver = context

    establish(sender, receiver)

    for handshake in (sender, receiver):

        assert handshake._private_key is None
        assert handshake._material is None
        assert handshake._hello is None
        assert handshake._transcript is None


def test_failure_clears_material(context):

    sender, _ = context

    sender.start()

    sender.fail()

    assert sender._private_key is None
    assert sender._material is None
    assert sender._hello is None


def test_invalid_finish_rejected(context):

    sender, receiver = context

    hello = sender.start()

    response = receiver.handle(hello)

    finish = sender.handle(response)

    message_type, payload = (
        decode_e2e_message(finish)
    )

    payload["confirmation"] = b"\x00" * 32

    invalid = encode_e2e_message(
        message_type,
        payload,
    )

    with pytest.raises(E2EError):

        receiver.handle(invalid)

    assert not receiver.is_established


@pytest.fixture
def managers():

    identities = [
        make_identity()
        for _ in range(5)
    ]

    route = TunnelRoute(
        source_node_id=identities[0].node_id,
        relay_node_ids=tuple(
            identity.node_id
            for identity in identities[1:4]
        ),
        destination_node_id=identities[4].node_id,
    )

    tunnel = Tunnel(route=route)

    result = []

    for identity in identities:

        storage = TunnelStorage(
            identity.node_id
        )

        entry = storage.add(tunnel)

        for node_id in route.nodes[1:]:

            entry.state_machine.confirm_node(
                node_id
            )

        entry.state_machine.activate()

        manager = E2ESessionManager(
            identity=identity,
            storage=storage,
        )

        result.append(manager)

    return identities, tunnel, result


def establish_managers(managers):

    identities, tunnel, nodes = managers

    source = nodes[0]
    destination = nodes[4]

    tunnel_id = tunnel.tunnel_id

    source_key = identities[0].public_key
    destination_key = identities[4].public_key

    hello = source.start(
        tunnel_id,
        peer_public_key=destination_key,
    )

    response = destination.handle(
        tunnel_id,
        hello,
        peer_public_key=source_key,
    )

    finish = source.handle(
        tunnel_id,
        response,
        peer_public_key=destination_key,
    )

    ready = destination.handle(
        tunnel_id,
        finish,
        peer_public_key=source_key,
    )

    source.handle(
        tunnel_id,
        ready,
        peer_public_key=destination_key,
    )

    return tunnel_id


def test_manager_handshake(managers):

    _, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    assert nodes[0].is_established(tunnel_id)
    assert nodes[4].is_established(tunnel_id)

    for relay in nodes[1:4]:

        assert len(relay) == 0


@pytest.mark.parametrize(
    "relay_index",
    [1, 2, 3],
)
def test_relay_cannot_create_session(
    managers,
    relay_index,
):

    identities, tunnel, nodes = managers

    with pytest.raises(E2EError):

        nodes[relay_index].create(
            tunnel.tunnel_id,
            peer_public_key=identities[0].public_key,
        )


def test_manager_encrypt_decrypt(managers):

    _, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    plaintext = b"MANAGER_SECRET_MESSAGE"

    encoded = nodes[0].encrypt(
        tunnel_id,
        plaintext,
    )

    assert plaintext not in encoded

    assert (
        nodes[4].decrypt(
            tunnel_id,
            encoded,
        )
        == plaintext
    )


def test_manager_rejects_replayed_data(managers):

    _, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    encoded = nodes[0].encrypt(
        tunnel_id,
        b"REPLAY_TEST",
    )

    nodes[4].decrypt(
        tunnel_id,
        encoded,
    )

    with pytest.raises(E2EError):

        nodes[4].decrypt(
            tunnel_id,
            encoded,
        )


def test_manager_rejects_duplicate_session(managers):

    identities, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    with pytest.raises(E2EError):

        nodes[0].create(
            tunnel_id,
            peer_public_key=identities[4].public_key,
        )


def test_manager_rejects_inactive_tunnel(managers):

    _, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    entry = nodes[0].storage.require(
        tunnel_id
    )

    entry.state_machine.mark_degraded()

    with pytest.raises(E2EError):

        nodes[0].encrypt(
            tunnel_id,
            b"INVALID",
        )


def test_manager_cleanup_removed_tunnel(managers):

    _, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    source = nodes[0]

    session = source.get_session(
        tunnel_id
    )

    entry = source.storage.require(
        tunnel_id
    )

    entry.state_machine.begin_close()
    entry.state_machine.finish_close()

    source.storage.remove(
        tunnel_id
    )

    removed = source.cleanup()

    assert tunnel_id in removed
    assert source.get(tunnel_id) is None
    assert session.closed


def test_manager_cannot_restart_closed_session(
    managers,
):

    identities, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    source = nodes[0]

    source.close(tunnel_id)

    with pytest.raises(E2EError):

        source.start(
            tunnel_id,
            peer_public_key=identities[4].public_key,
        )


def test_manager_close_all(managers):

    _, _, nodes = managers

    tunnel_id = establish_managers(
        managers
    )

    source = nodes[0]

    session = source.get_session(
        tunnel_id
    )

    source.close_all()

    assert session.closed

    assert not source.is_established(
        tunnel_id
    )
