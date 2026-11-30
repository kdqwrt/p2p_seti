
from __future__ import annotations

import hashlib
import hmac

import msgpack

from p2p.tunnel.e2e import (
    E2EError,
    E2E_DOMAIN,
    E2E_VERSION,
    check_bytes,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    validate_e2e_message,
)


def confirmation_data(
    *,
    message_type: E2EMessageType,
    tunnel_id: bytes,
    transcript: bytes,
) -> bytes:

    check_bytes(tunnel_id, 16, "TunnelID")
    check_bytes(transcript, 32, "transcript")

    if not isinstance(
        message_type,
        E2EMessageType,
    ):
        raise E2EError(
            "Invalid confirmation type"
        )

    if message_type == E2EMessageType.FINISH:

        role = b"source"
        label = b"FINISH"

    elif message_type == E2EMessageType.READY:

        role = b"destination"
        label = b"READY"

    else:

        raise E2EError(
            "Invalid confirmation type"
        )

    return msgpack.packb(
        [
            E2E_DOMAIN,
            E2E_VERSION,
            b"key-confirmation",
            label,
            role,
            tunnel_id,
            transcript,
        ],
        use_bin_type=True,
    )


def confirmation_key(
    material: bytes,
    message_type: E2EMessageType,
) -> bytes:

    check_bytes(
        material,
        136,
        "session material",
    )

    if not isinstance(
        message_type,
        E2EMessageType,
    ):
        raise E2EError(
            "Invalid confirmation type"
        )

    if message_type == E2EMessageType.FINISH:

        return material[72:104]

    if message_type == E2EMessageType.READY:

        return material[104:136]

    raise E2EError(
        "Invalid confirmation type"
    )


def create_confirmation(
    *,
    message_type: E2EMessageType,
    tunnel_id: bytes,
    transcript: bytes,
    material: bytes,
) -> dict:

    key = confirmation_key(
        material,
        message_type,
    )

    data = confirmation_data(
        message_type=message_type,
        tunnel_id=tunnel_id,
        transcript=transcript,
    )

    confirmation = hmac.new(
        key,
        data,
        hashlib.sha256,
    ).digest()

    payload = {
        "tunnel_id": tunnel_id,
        "transcript": transcript,
        "confirmation": confirmation,
    }

    validate_e2e_message(
        message_type,
        payload,
    )

    return payload


def verify_confirmation(
    payload: dict,
    *,
    message_type: E2EMessageType,
    tunnel_id: bytes,
    transcript: bytes,
    material: bytes,
) -> None:

    key = confirmation_key(
        material,
        message_type,
    )

    data = confirmation_data(
        message_type=message_type,
        tunnel_id=tunnel_id,
        transcript=transcript,
    )

    validate_e2e_message(
        message_type,
        payload,
    )

    if payload["tunnel_id"] != tunnel_id:

        raise E2EError(
            "Confirmation TunnelID mismatch"
        )

    if not hmac.compare_digest(
        payload["transcript"],
        transcript,
    ):

        raise E2EError(
            "Confirmation transcript mismatch"
        )

    expected = hmac.new(
        key,
        data,
        hashlib.sha256,
    ).digest()

    if not hmac.compare_digest(
        payload["confirmation"],
        expected,
    ):

        raise E2EError(
            "E2E key confirmation failed"
        )


def create_finish(
    *,
    tunnel_id: bytes,
    transcript: bytes,
    material: bytes,
) -> dict:

    return create_confirmation(
        message_type=E2EMessageType.FINISH,
        tunnel_id=tunnel_id,
        transcript=transcript,
        material=material,
    )


def verify_finish(
    payload: dict,
    *,
    tunnel_id: bytes,
    transcript: bytes,
    material: bytes,
) -> None:

    verify_confirmation(
        payload,
        message_type=E2EMessageType.FINISH,
        tunnel_id=tunnel_id,
        transcript=transcript,
        material=material,
    )


def create_ready(
    *,
    tunnel_id: bytes,
    transcript: bytes,
    material: bytes,
) -> dict:

    return create_confirmation(
        message_type=E2EMessageType.READY,
        tunnel_id=tunnel_id,
        transcript=transcript,
        material=material,
    )


def verify_ready(
    payload: dict,
    *,
    tunnel_id: bytes,
    transcript: bytes,
    material: bytes,
) -> None:

    verify_confirmation(
        payload,
        message_type=E2EMessageType.READY,
        tunnel_id=tunnel_id,
        transcript=transcript,
        material=material,
    )
