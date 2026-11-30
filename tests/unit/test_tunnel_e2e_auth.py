
import secrets

import pytest

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from p2p.identity.identity import NodeIdentity

from p2p.tunnel.e2e import (
    E2EError,
    E2ESession,
    derive_session_material,
    ephemeral_public_key,
)

from p2p.tunnel.e2e_auth import (
    create_hello,
    verify_hello,
    create_response,
    verify_response,
    verify_identity_signature,
    hello_signature_data,
    response_signature_data,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    encode_e2e_message,
    decode_e2e_message,
)


def make_identity():

    return NodeIdentity.from_private_key(
        Ed25519PrivateKey.generate()
    )


@pytest.fixture
def context():

    source = make_identity()
    destination = make_identity()
    attacker = make_identity()

    tunnel_id = secrets.token_bytes(16)

    source_private, hello = create_hello(
        identity=source,
        tunnel_id=tunnel_id,
        destination_node_id=destination.node_id,
    )

    destination_private, response = create_response(
        identity=destination,
        hello=hello,
        tunnel_id=tunnel_id,
        source_node_id=source.node_id,
        source_public_key=source.public_key,
    )

    return {
        "source": source,
        "destination": destination,
        "attacker": attacker,
        "tunnel_id": tunnel_id,
        "source_private": source_private,
        "destination_private": destination_private,
        "hello": hello,
        "response": response,
    }


def check_hello(context, payload=None, **overrides):

    options = {
        "tunnel_id": context["tunnel_id"],
        "source_node_id": context["source"].node_id,
        "destination_node_id": context[
            "destination"
        ].node_id,
        "source_public_key": context[
            "source"
        ].public_key,
    }

    options.update(overrides)

    verify_hello(
        context["hello"] if payload is None else payload,
        **options,
    )


def check_response(context, payload=None, **overrides):

    options = {
        "hello": context["hello"],
        "tunnel_id": context["tunnel_id"],
        "source_node_id": context["source"].node_id,
        "destination_node_id": context[
            "destination"
        ].node_id,
        "destination_public_key": context[
            "destination"
        ].public_key,
    }

    options.update(overrides)

    return verify_response(
        context["response"] if payload is None else payload,
        **options,
    )


def change_field(payload, field):

    changed = dict(payload)

    value = bytearray(changed[field])
    value[0] ^= 1

    changed[field] = bytes(value)

    return changed


def test_valid_hello(context):

    check_hello(context)


def test_valid_response(context):

    transcript = check_response(context)

    assert len(transcript) == 32

    assert transcript == context[
        "response"
    ]["transcript"]


def test_hello_ephemeral_matches_private_key(context):

    assert (
        ephemeral_public_key(
            context["source_private"]
        )
        == context["hello"]["source_ephemeral"]
    )


def test_response_ephemeral_matches_private_key(context):

    assert (
        ephemeral_public_key(
            context["destination_private"]
        )
        == context["response"]["destination_ephemeral"]
    )


def test_hello_signature_size(context):

    assert len(
        context["hello"]["signature"]
    ) == 64


def test_response_signature_size(context):

    assert len(
        context["response"]["signature"]
    ) == 64


@pytest.mark.parametrize(
    "field",
    [
        "tunnel_id",
        "source_node_id",
        "destination_node_id",
        "source_ephemeral",
        "source_nonce",
        "signature",
    ],
)
def test_modified_hello_rejected(context, field):

    changed = change_field(
        context["hello"],
        field,
    )

    with pytest.raises(E2EError):

        check_hello(context, changed)


@pytest.mark.parametrize(
    "field",
    [
        "tunnel_id",
        "source_node_id",
        "destination_node_id",
        "destination_ephemeral",
        "destination_nonce",
        "transcript",
        "signature",
    ],
)
def test_modified_response_rejected(context, field):

    changed = change_field(
        context["response"],
        field,
    )

    with pytest.raises(E2EError):

        check_response(context, changed)


def test_wrong_source_public_key(context):

    with pytest.raises(
        E2EError,
        match="NodeID mismatch",
    ):

        check_hello(
            context,
            source_public_key=context[
                "attacker"
            ].public_key,
        )


def test_wrong_destination_public_key(context):

    with pytest.raises(
        E2EError,
        match="NodeID mismatch",
    ):

        check_response(
            context,
            destination_public_key=context[
                "attacker"
            ].public_key,
        )


def test_forged_hello_signature(context):

    forged = dict(context["hello"])

    forged["signature"] = context[
        "attacker"
    ].sign(
        hello_signature_data(forged)
    )

    with pytest.raises(
        E2EError,
        match="Invalid E2E identity signature",
    ):

        check_hello(context, forged)


def test_forged_response_signature(context):

    forged = dict(context["response"])

    forged["signature"] = context[
        "attacker"
    ].sign(
        response_signature_data(
            forged["transcript"]
        )
    )

    with pytest.raises(
        E2EError,
        match="Invalid E2E identity signature",
    ):

        check_response(context, forged)


def test_hello_from_another_tunnel(context):

    with pytest.raises(
        E2EError,
        match="TunnelID mismatch",
    ):

        check_hello(
            context,
            tunnel_id=secrets.token_bytes(16),
        )


def test_response_from_another_tunnel(context):

    with pytest.raises(
        E2EError,
        match="TunnelID mismatch",
    ):

        check_response(
            context,
            tunnel_id=secrets.token_bytes(16),
        )


def test_old_response_rejected_for_new_hello(context):

    _, new_hello = create_hello(
        identity=context["source"],
        tunnel_id=context["tunnel_id"],
        destination_node_id=context[
            "destination"
        ].node_id,
    )

    with pytest.raises(
        E2EError,
        match="transcript mismatch",
    ):

        check_response(
            context,
            hello=new_hello,
        )


def test_response_requires_valid_hello(context):

    invalid_hello = change_field(
        context["hello"],
        "signature",
    )

    with pytest.raises(E2EError):

        create_response(
            identity=context["destination"],
            hello=invalid_hello,
            tunnel_id=context["tunnel_id"],
            source_node_id=context["source"].node_id,
            source_public_key=context[
                "source"
            ].public_key,
        )


def test_response_cannot_be_used_as_hello_signature(
    context,
):

    forged = dict(context["hello"])

    forged["signature"] = context[
        "response"
    ]["signature"]

    with pytest.raises(E2EError):

        check_hello(context, forged)


def test_hello_signature_domain_separation(context):

    hello_data = hello_signature_data(
        context["hello"]
    )

    response_data = response_signature_data(
        context["response"]["transcript"]
    )

    assert hello_data != response_data

    with pytest.raises(E2EError):

        verify_identity_signature(
            node_id=context["source"].node_id,
            public_key=context["source"].public_key,
            signature=context["hello"]["signature"],
            data=response_data,
        )


def test_fresh_hello_parameters(context):

    _, second = create_hello(
        identity=context["source"],
        tunnel_id=context["tunnel_id"],
        destination_node_id=context[
            "destination"
        ].node_id,
    )

    assert (
        second["source_nonce"]
        != context["hello"]["source_nonce"]
    )

    assert (
        second["source_ephemeral"]
        != context["hello"]["source_ephemeral"]
    )


def test_fresh_response_parameters(context):

    _, second = create_response(
        identity=context["destination"],
        hello=context["hello"],
        tunnel_id=context["tunnel_id"],
        source_node_id=context["source"].node_id,
        source_public_key=context["source"].public_key,
    )

    assert (
        second["destination_nonce"]
        != context["response"]["destination_nonce"]
    )

    assert (
        second["destination_ephemeral"]
        != context["response"]["destination_ephemeral"]
    )

    assert (
        second["transcript"]
        != context["response"]["transcript"]
    )


def test_hello_wire_roundtrip(context):

    encoded = encode_e2e_message(
        E2EMessageType.HELLO,
        context["hello"],
    )

    message_type, decoded = decode_e2e_message(
        encoded
    )

    assert message_type == E2EMessageType.HELLO

    check_hello(context, decoded)


def test_response_wire_roundtrip(context):

    encoded = encode_e2e_message(
        E2EMessageType.RESPONSE,
        context["response"],
    )

    message_type, decoded = decode_e2e_message(
        encoded
    )

    assert message_type == E2EMessageType.RESPONSE

    check_response(context, decoded)


def test_authenticated_key_agreement(context):

    transcript = check_response(context)

    source_material = derive_session_material(
        private_key=context["source_private"],
        peer_public_key=context[
            "response"
        ]["destination_ephemeral"],
        transcript=transcript,
    )

    destination_material = derive_session_material(
        private_key=context["destination_private"],
        peer_public_key=context[
            "hello"
        ]["source_ephemeral"],
        transcript=transcript,
    )

    assert source_material == destination_material

    assert len(source_material) == 136


def test_authenticated_bidirectional_encryption(
    context,
):

    transcript = check_response(context)

    source_material = derive_session_material(
        private_key=context["source_private"],
        peer_public_key=context[
            "response"
        ]["destination_ephemeral"],
        transcript=transcript,
    )

    destination_material = derive_session_material(
        private_key=context["destination_private"],
        peer_public_key=context[
            "hello"
        ]["source_ephemeral"],
        transcript=transcript,
    )

    source_session = E2ESession(
        tunnel_id=context["tunnel_id"],
        transcript=transcript,
        material=source_material,
        is_source=True,
    )

    destination_session = E2ESession(
        tunnel_id=context["tunnel_id"],
        transcript=transcript,
        material=destination_material,
        is_source=False,
    )

    message = b"AUTHENTICATED_SECRET_MESSAGE"

    packet = source_session.encrypt(message)

    assert message not in packet

    assert (
        destination_session.decrypt(packet)
        == message
    )

    response = b"AUTHENTICATED_RESPONSE"

    packet = destination_session.encrypt(response)

    assert (
        source_session.decrypt(packet)
        == response
    )
