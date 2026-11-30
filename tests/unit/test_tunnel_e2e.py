
import secrets

import pytest

from p2p.tunnel.e2e import (
    E2EError,
    E2ESession,
    MAX_E2E_PLAINTEXT,
    MAX_E2E_COUNTER,
    generate_ephemeral_key,
    ephemeral_public_key,
    create_transcript,
    derive_session_material,
)


@pytest.fixture
def context():

    source_private = generate_ephemeral_key()
    destination_private = generate_ephemeral_key()

    source_public = ephemeral_public_key(
        source_private
    )

    destination_public = ephemeral_public_key(
        destination_private
    )

    fields = {
        "tunnel_id": secrets.token_bytes(16),
        "source_node_id": secrets.token_bytes(32),
        "destination_node_id": secrets.token_bytes(32),
        "source_ephemeral": source_public,
        "destination_ephemeral": destination_public,
        "source_nonce": secrets.token_bytes(32),
        "destination_nonce": secrets.token_bytes(32),
    }

    transcript = create_transcript(**fields)

    source_material = derive_session_material(
        private_key=source_private,
        peer_public_key=destination_public,
        transcript=transcript,
    )

    destination_material = derive_session_material(
        private_key=destination_private,
        peer_public_key=source_public,
        transcript=transcript,
    )

    return {
        "fields": fields,
        "transcript": transcript,
        "source_material": source_material,
        "destination_material": destination_material,
        "source_private": source_private,
    }


@pytest.fixture
def sessions(context):

    common = {
        "tunnel_id": context["fields"]["tunnel_id"],
        "transcript": context["transcript"],
    }

    source = E2ESession(
        **common,
        material=context["source_material"],
        is_source=True,
    )

    destination = E2ESession(
        **common,
        material=context["destination_material"],
        is_source=False,
    )

    return source, destination


def test_ephemeral_keys_are_unique():

    first = ephemeral_public_key(
        generate_ephemeral_key()
    )

    second = ephemeral_public_key(
        generate_ephemeral_key()
    )

    assert len(first) == 32
    assert len(second) == 32
    assert first != second


def test_shared_session_material(context):

    assert (
        context["source_material"]
        == context["destination_material"]
    )

    assert len(context["source_material"]) == 136


def test_direction_keys_are_different(context):

    material = context["source_material"]

    assert material[:32] != material[32:64]


def test_transcript_is_deterministic(context):

    assert (
        create_transcript(**context["fields"])
        == context["transcript"]
    )


@pytest.mark.parametrize(
    "field",
    [
        "tunnel_id",
        "source_node_id",
        "destination_node_id",
        "source_ephemeral",
        "destination_ephemeral",
        "source_nonce",
        "destination_nonce",
    ],
)
def test_transcript_binds_every_field(context, field):

    changed = dict(context["fields"])

    changed[field] = secrets.token_bytes(
        len(changed[field])
    )

    assert (
        create_transcript(**changed)
        != context["transcript"]
    )


def test_different_transcript_changes_keys(context):

    material = derive_session_material(
        private_key=context["source_private"],
        peer_public_key=context["fields"][
            "destination_ephemeral"
        ],
        transcript=secrets.token_bytes(32),
    )

    assert material != context["source_material"]


def test_forward_encryption(sessions):

    source, destination = sessions

    message = b"SECRET_E2E_MESSAGE"

    packet = source.encrypt(message)

    assert message not in packet
    assert destination.decrypt(packet) == message


def test_backward_encryption(sessions):

    source, destination = sessions

    packet = destination.encrypt(b"response")

    assert source.decrypt(packet) == b"response"


def test_unicode_message(sessions):

    source, destination = sessions

    message = "Защищённое сообщение".encode("utf-8")

    assert destination.decrypt(
        source.encrypt(message)
    ) == message


def test_binary_message(sessions):

    source, destination = sessions

    message = bytes(range(256))

    assert destination.decrypt(
        source.encrypt(message)
    ) == message


def test_maximum_message_size(sessions):

    source, destination = sessions

    message = b"x" * MAX_E2E_PLAINTEXT

    packet = source.encrypt(message)

    assert len(packet) == MAX_E2E_PLAINTEXT + 24
    assert destination.decrypt(packet) == message


def test_multiple_messages(sessions):

    source, destination = sessions

    for number in range(10):

        message = str(number).encode()

        assert destination.decrypt(
            source.encrypt(message)
        ) == message

    assert source.send_counter == 10
    assert destination.recv_counter == 10


def test_bidirectional_counters(sessions):

    source, destination = sessions

    destination.decrypt(source.encrypt(b"forward"))

    source.decrypt(destination.encrypt(b"backward"))

    assert source.send_counter == 1
    assert source.recv_counter == 1

    assert destination.send_counter == 1
    assert destination.recv_counter == 1


def test_same_plaintext_different_ciphertext(sessions):

    source, destination = sessions

    first = source.encrypt(b"same message")
    second = source.encrypt(b"same message")

    assert first != second

    assert destination.decrypt(first) == b"same message"
    assert destination.decrypt(second) == b"same message"


def test_replay_rejected(sessions):

    source, destination = sessions

    packet = source.encrypt(b"message")

    destination.decrypt(packet)

    with pytest.raises(E2EError, match="Replay"):
        destination.decrypt(packet)


def test_out_of_order_rejected(sessions):

    source, destination = sessions

    first = source.encrypt(b"first")
    second = source.encrypt(b"second")

    with pytest.raises(E2EError, match="out-of-order"):
        destination.decrypt(second)

    assert destination.recv_counter == 0

    assert destination.decrypt(first) == b"first"
    assert destination.decrypt(second) == b"second"


@pytest.mark.parametrize(
    "position",
    [8, 10, -1],
)
def test_tampering_rejected(sessions, position):

    source, destination = sessions

    original = source.encrypt(b"secret message")

    changed = bytearray(original)
    changed[position] ^= 1

    with pytest.raises(
        E2EError,
        match="authentication failed",
    ):
        destination.decrypt(bytes(changed))

    assert destination.recv_counter == 0

    assert destination.decrypt(original) == b"secret message"


def test_counter_tampering(sessions):

    source, destination = sessions

    packet = bytearray(
        source.encrypt(b"message")
    )

    packet[7] ^= 1

    with pytest.raises(E2EError, match="Replay"):
        destination.decrypt(bytes(packet))


def test_wrong_direction(sessions):

    source, destination = sessions

    packet = source.encrypt(b"message")

    with pytest.raises(E2EError):
        source.decrypt(packet)


def test_cross_tunnel_packet_rejected(context, sessions):

    source, destination = sessions

    other = E2ESession(
        tunnel_id=secrets.token_bytes(16),
        transcript=context["transcript"],
        material=context["destination_material"],
        is_source=False,
    )

    packet = source.encrypt(b"secret")

    with pytest.raises(E2EError):
        other.decrypt(packet)


def test_wrong_transcript_rejected(context, sessions):

    source, destination = sessions

    other = E2ESession(
        tunnel_id=context["fields"]["tunnel_id"],
        transcript=secrets.token_bytes(32),
        material=context["destination_material"],
        is_source=False,
    )

    with pytest.raises(E2EError):
        other.decrypt(source.encrypt(b"secret"))


def test_wrong_keys_rejected(context, sessions):

    source, destination = sessions

    other = E2ESession(
        tunnel_id=context["fields"]["tunnel_id"],
        transcript=context["transcript"],
        material=secrets.token_bytes(136),
        is_source=False,
    )

    with pytest.raises(E2EError):
        other.decrypt(source.encrypt(b"secret"))


@pytest.mark.parametrize(
    "message",
    [
        b"",
        "not bytes",
        None,
        b"x" * (MAX_E2E_PLAINTEXT + 1),
    ],
    ids=[
        "empty",
        "string",
        "none",
        "oversized",
    ],
)
def test_invalid_plaintext(sessions, message):

    source, destination = sessions

    with pytest.raises(E2EError):
        source.encrypt(message)

    assert source.send_counter == 0


@pytest.mark.parametrize(
    "packet",
    [
        b"",
        b"short",
        None,
        "not bytes",
        b"x" * (MAX_E2E_PLAINTEXT + 25),
    ],
    ids=[
        "empty",
        "short",
        "none",
        "string",
        "oversized",
    ],
)
def test_invalid_encrypted_packet(sessions, packet):

    source, destination = sessions

    with pytest.raises(E2EError):
        destination.decrypt(packet)

    assert destination.recv_counter == 0


def test_send_counter_exhaustion(sessions):

    source, destination = sessions

    source._send_counter = MAX_E2E_COUNTER + 1

    with pytest.raises(E2EError, match="exhausted"):
        source.encrypt(b"message")


def test_receive_counter_exhaustion(sessions):

    source, destination = sessions

    packet = source.encrypt(b"message")

    destination._recv_counter = MAX_E2E_COUNTER + 1

    with pytest.raises(E2EError, match="exhausted"):
        destination.decrypt(packet)


def test_closed_session_cannot_encrypt(sessions):

    source, destination = sessions

    source.close()

    assert source.closed

    with pytest.raises(E2EError, match="closed"):
        source.encrypt(b"message")


def test_closed_session_cannot_decrypt(sessions):

    source, destination = sessions

    packet = source.encrypt(b"message")

    destination.close()

    with pytest.raises(E2EError, match="closed"):
        destination.decrypt(packet)


def test_close_is_idempotent(sessions):

    source, destination = sessions

    source.close()
    source.close()

    assert source.closed
    assert source._send_key is None
    assert source._recv_key is None


def test_invalid_peer_public_key(context):

    with pytest.raises(E2EError):

        derive_session_material(
            private_key=context["source_private"],
            peer_public_key=b"\x00" * 32,
            transcript=context["transcript"],
        )


def test_identical_endpoints_rejected(context):

    fields = dict(context["fields"])

    fields["destination_node_id"] = fields["source_node_id"]

    with pytest.raises(E2EError):
        create_transcript(**fields)
