
import secrets

import pytest

from p2p.tunnel.e2e import (
    E2EError,
    E2ESession,
    generate_ephemeral_key,
    ephemeral_public_key,
    create_transcript,
    derive_session_material,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    encode_e2e_message,
    decode_e2e_message,
)

from p2p.tunnel.e2e_confirmation import (
    confirmation_key,
    confirmation_data,
    create_confirmation,
    verify_confirmation,
    create_finish,
    verify_finish,
    create_ready,
    verify_ready,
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

    tunnel_id = secrets.token_bytes(16)

    transcript = create_transcript(
        tunnel_id=tunnel_id,
        source_node_id=secrets.token_bytes(32),
        destination_node_id=secrets.token_bytes(32),
        source_ephemeral=source_public,
        destination_ephemeral=destination_public,
        source_nonce=secrets.token_bytes(32),
        destination_nonce=secrets.token_bytes(32),
    )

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
        "tunnel_id": tunnel_id,
        "transcript": transcript,
        "source_material": source_material,
        "destination_material": destination_material,
    }


def options(context, side="source"):

    return {
        "tunnel_id": context["tunnel_id"],
        "transcript": context["transcript"],
        "material": context[f"{side}_material"],
    }


def change_bytes(value):

    changed = bytearray(value)
    changed[0] ^= 1

    return bytes(changed)


def test_finish_confirmation(context):

    finish = create_finish(
        **options(context)
    )

    verify_finish(
        finish,
        **options(context, "destination"),
    )


def test_ready_confirmation(context):

    ready = create_ready(
        **options(context, "destination")
    )

    verify_ready(
        ready,
        **options(context),
    )


def test_confirmation_keys_are_separate(context):

    material = context["source_material"]

    finish_key = confirmation_key(
        material,
        E2EMessageType.FINISH,
    )

    ready_key = confirmation_key(
        material,
        E2EMessageType.READY,
    )

    assert len(finish_key) == 32
    assert len(ready_key) == 32

    assert finish_key != ready_key

    assert finish_key == material[72:104]
    assert ready_key == material[104:136]

    assert finish_key != material[:32]
    assert ready_key != material[32:64]


def test_confirmation_domains_are_separate(context):

    common = {
        "tunnel_id": context["tunnel_id"],
        "transcript": context["transcript"],
    }

    finish_data = confirmation_data(
        message_type=E2EMessageType.FINISH,
        **common,
    )

    ready_data = confirmation_data(
        message_type=E2EMessageType.READY,
        **common,
    )

    assert finish_data != ready_data


def test_finish_and_ready_are_different(context):

    finish = create_finish(
        **options(context)
    )

    ready = create_ready(
        **options(context)
    )

    assert (
        finish["confirmation"]
        != ready["confirmation"]
    )


@pytest.mark.parametrize(
    "message_type",
    [
        E2EMessageType.FINISH,
        E2EMessageType.READY,
    ],
)
def test_confirmation_size(context, message_type):

    payload = create_confirmation(
        message_type=message_type,
        **options(context),
    )

    assert len(payload["confirmation"]) == 32


@pytest.mark.parametrize(
    "message_type",
    [
        E2EMessageType.FINISH,
        E2EMessageType.READY,
    ],
)
@pytest.mark.parametrize(
    "field",
    [
        "tunnel_id",
        "transcript",
        "confirmation",
    ],
)
def test_modified_confirmation_rejected(
    context,
    message_type,
    field,
):

    payload = create_confirmation(
        message_type=message_type,
        **options(context),
    )

    payload[field] = change_bytes(
        payload[field]
    )

    with pytest.raises(E2EError):

        verify_confirmation(
            payload,
            message_type=message_type,
            **options(context, "destination"),
        )


@pytest.mark.parametrize(
    "message_type",
    [
        E2EMessageType.FINISH,
        E2EMessageType.READY,
    ],
)
def test_wrong_material_rejected(
    context,
    message_type,
):

    payload = create_confirmation(
        message_type=message_type,
        **options(context),
    )

    wrong_options = options(context)

    wrong_options["material"] = (
        secrets.token_bytes(136)
    )

    with pytest.raises(
        E2EError,
        match="confirmation failed",
    ):

        verify_confirmation(
            payload,
            message_type=message_type,
            **wrong_options,
        )


def test_finish_cannot_replace_ready(context):

    finish = create_finish(
        **options(context)
    )

    with pytest.raises(
        E2EError,
        match="confirmation failed",
    ):

        verify_ready(
            finish,
            **options(context),
        )


def test_ready_cannot_replace_finish(context):

    ready = create_ready(
        **options(context)
    )

    with pytest.raises(
        E2EError,
        match="confirmation failed",
    ):

        verify_finish(
            ready,
            **options(context),
        )


def test_confirmation_from_another_tunnel(context):

    finish = create_finish(
        **options(context)
    )

    wrong_options = options(context)

    wrong_options["tunnel_id"] = (
        secrets.token_bytes(16)
    )

    with pytest.raises(
        E2EError,
        match="TunnelID mismatch",
    ):

        verify_finish(
            finish,
            **wrong_options,
        )


def test_confirmation_from_old_session(context):

    ready = create_ready(
        **options(context)
    )

    wrong_options = options(context)

    wrong_options["transcript"] = (
        secrets.token_bytes(32)
    )

    with pytest.raises(
        E2EError,
        match="transcript mismatch",
    ):

        verify_ready(
            ready,
            **wrong_options,
        )


def test_changed_transcript_with_old_hmac(context):

    finish = create_finish(
        **options(context)
    )

    changed_transcript = secrets.token_bytes(32)

    finish["transcript"] = changed_transcript

    wrong_options = options(context)

    wrong_options["transcript"] = (
        changed_transcript
    )

    with pytest.raises(
        E2EError,
        match="confirmation failed",
    ):

        verify_finish(
            finish,
            **wrong_options,
        )


def test_changed_tunnel_with_old_hmac(context):

    finish = create_finish(
        **options(context)
    )

    changed_tunnel = secrets.token_bytes(16)

    finish["tunnel_id"] = changed_tunnel

    wrong_options = options(context)

    wrong_options["tunnel_id"] = changed_tunnel

    with pytest.raises(
        E2EError,
        match="confirmation failed",
    ):

        verify_finish(
            finish,
            **wrong_options,
        )


@pytest.mark.parametrize(
    "message_type",
    [
        E2EMessageType.HELLO,
        E2EMessageType.RESPONSE,
        E2EMessageType.DATA,
        3,
        None,
    ],
)
def test_invalid_confirmation_type(
    context,
    message_type,
):

    with pytest.raises(E2EError):

        create_confirmation(
            message_type=message_type,
            **options(context),
        )


@pytest.mark.parametrize(
    "material",
    [
        b"",
        b"x" * 135,
        b"x" * 137,
        None,
        "invalid",
    ],
    ids=[
        "empty",
        "short",
        "long",
        "none",
        "string",
    ],
)
def test_invalid_session_material(
    context,
    material,
):

    wrong_options = options(context)

    wrong_options["material"] = material

    with pytest.raises(E2EError):

        create_finish(
            **wrong_options
        )


@pytest.mark.parametrize(
    "field",
    [
        "tunnel_id",
        "transcript",
        "confirmation",
    ],
)
def test_missing_confirmation_field(
    context,
    field,
):

    finish = create_finish(
        **options(context)
    )

    finish.pop(field)

    with pytest.raises(E2EError):

        verify_finish(
            finish,
            **options(context),
        )


def test_extra_confirmation_field(context):

    ready = create_ready(
        **options(context)
    )

    ready["unexpected"] = b"invalid"

    with pytest.raises(E2EError):

        verify_ready(
            ready,
            **options(context),
        )


@pytest.mark.parametrize(
    "message_type",
    [
        E2EMessageType.FINISH,
        E2EMessageType.READY,
    ],
)
def test_confirmation_wire_roundtrip(
    context,
    message_type,
):

    payload = create_confirmation(
        message_type=message_type,
        **options(context),
    )

    encoded = encode_e2e_message(
        message_type,
        payload,
    )

    decoded_type, decoded = decode_e2e_message(
        encoded
    )

    assert decoded_type == message_type
    assert decoded == payload

    verify_confirmation(
        decoded,
        message_type=decoded_type,
        **options(context, "destination"),
    )


def test_mutual_confirmation_and_encryption(context):

    finish = create_finish(
        **options(context)
    )

    verify_finish(
        finish,
        **options(context, "destination"),
    )

    ready = create_ready(
        **options(context, "destination")
    )

    verify_ready(
        ready,
        **options(context),
    )

    source_session = E2ESession(
        **options(context),
        is_source=True,
    )

    destination_session = E2ESession(
        **options(context, "destination"),
        is_source=False,
    )

    message = b"CONFIRMED_E2E_SECRET"

    packet = source_session.encrypt(message)

    assert message not in packet

    assert (
        destination_session.decrypt(packet)
        == message
    )

    response = b"CONFIRMED_E2E_RESPONSE"

    packet = destination_session.encrypt(response)

    assert (
        source_session.decrypt(packet)
        == response
    )
