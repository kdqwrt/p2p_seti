
from __future__ import annotations

import hashlib

import msgpack

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


E2E_DOMAIN = b"p2p-tunnel-e2e-v1"
E2E_VERSION = 1

MAX_E2E_PLAINTEXT = 50000
MAX_E2E_COUNTER = 2**64 - 1


class E2EError(RuntimeError):
    """Ошибка сквозного шифрования."""


def check_bytes(
    value: bytes,
    size: int,
    name: str,
) -> bytes:

    if not isinstance(value, bytes) or len(value) != size:
        raise E2EError(
            f"Invalid {name}: expected {size} bytes"
        )

    return value


def generate_ephemeral_key() -> X25519PrivateKey:
    return X25519PrivateKey.generate()


def ephemeral_public_key(
    private_key: X25519PrivateKey,
) -> bytes:

    return private_key.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )


def create_transcript(
    *,
    tunnel_id: bytes,
    source_node_id: bytes,
    destination_node_id: bytes,
    source_ephemeral: bytes,
    destination_ephemeral: bytes,
    source_nonce: bytes,
    destination_nonce: bytes,
) -> bytes:

    check_bytes(tunnel_id, 16, "TunnelID")
    check_bytes(source_node_id, 32, "source NodeID")
    check_bytes(destination_node_id, 32, "destination NodeID")

    check_bytes(source_ephemeral, 32, "source ephemeral key")
    check_bytes(destination_ephemeral, 32, "destination ephemeral key")

    check_bytes(source_nonce, 32, "source nonce")
    check_bytes(destination_nonce, 32, "destination nonce")

    if source_node_id == destination_node_id:
        raise E2EError("Identical tunnel endpoints")

    raw = msgpack.packb(
        [
            E2E_DOMAIN,
            E2E_VERSION,
            tunnel_id,
            b"source",
            source_node_id,
            b"destination",
            destination_node_id,
            source_ephemeral,
            destination_ephemeral,
            source_nonce,
            destination_nonce,
        ],
        use_bin_type=True,
    )

    return hashlib.sha256(raw).digest()


def derive_session_material(
    *,
    private_key: X25519PrivateKey,
    peer_public_key: bytes,
    transcript: bytes,
) -> bytes:

    check_bytes(peer_public_key, 32, "peer ephemeral key")
    check_bytes(transcript, 32, "transcript")

    try:
        peer = X25519PublicKey.from_public_bytes(
            peer_public_key
        )

        shared_secret = private_key.exchange(peer)

        return HKDF(
            algorithm=hashes.SHA256(),
            length=136,
            salt=transcript,
            info=E2E_DOMAIN + b"/session-keys",
        ).derive(shared_secret)

    except ValueError as exc:
        raise E2EError(
            "E2E key agreement failed"
        ) from exc


class E2ESession:
    """Сквозная криптографическая сессия конечного узла."""

    def __init__(
        self,
        *,
        tunnel_id: bytes,
        transcript: bytes,
        material: bytes,
        is_source: bool,
    ) -> None:

        self.tunnel_id = check_bytes(
            tunnel_id, 16, "TunnelID"
        )

        self.transcript = check_bytes(
            transcript, 32, "transcript"
        )

        check_bytes(material, 136, "session material")

        if type(is_source) is not bool:
            raise E2EError("Invalid endpoint role")

        self.is_source = is_source

        forward_key = material[0:32]
        backward_key = material[32:64]

        forward_prefix = material[64:68]
        backward_prefix = material[68:72]

        if is_source:
            self._send_key = AESGCM(forward_key)
            self._recv_key = AESGCM(backward_key)

            self._send_prefix = forward_prefix
            self._recv_prefix = backward_prefix

            self._send_direction = b"forward"
            self._recv_direction = b"backward"

        else:
            self._send_key = AESGCM(backward_key)
            self._recv_key = AESGCM(forward_key)

            self._send_prefix = backward_prefix
            self._recv_prefix = forward_prefix

            self._send_direction = b"backward"
            self._recv_direction = b"forward"

        self._send_counter = 0
        self._recv_counter = 0
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def send_counter(self) -> int:
        return self._send_counter

    @property
    def recv_counter(self) -> int:
        return self._recv_counter

    def _aad(
        self,
        direction: bytes,
        counter: int,
    ) -> bytes:

        return msgpack.packb(
            [
                E2E_DOMAIN,
                E2E_VERSION,
                self.tunnel_id,
                self.transcript,
                direction,
                counter,
            ],
            use_bin_type=True,
        )

    def encrypt(self, plaintext: bytes) -> bytes:

        if self._closed:
            raise E2EError("E2E session is closed")

        if not isinstance(plaintext, bytes):
            raise E2EError("Plaintext must be bytes")

        if not 0 < len(plaintext) <= MAX_E2E_PLAINTEXT:
            raise E2EError("Invalid plaintext size")

        if self._send_counter > MAX_E2E_COUNTER:
            raise E2EError("Send counter exhausted")

        counter = self._send_counter
        self._send_counter += 1

        counter_bytes = counter.to_bytes(8, "big")

        nonce = self._send_prefix + counter_bytes

        ciphertext = self._send_key.encrypt(
            nonce,
            plaintext,
            self._aad(
                self._send_direction,
                counter,
            ),
        )

        return counter_bytes + ciphertext

    def decrypt(self, packet: bytes) -> bytes:

        if self._closed:
            raise E2EError("E2E session is closed")

        if not isinstance(packet, bytes):
            raise E2EError("Encrypted packet must be bytes")

        if not 25 <= len(packet) <= MAX_E2E_PLAINTEXT + 24:
            raise E2EError("Invalid encrypted packet size")

        if self._recv_counter > MAX_E2E_COUNTER:
            raise E2EError("Receive counter exhausted")

        counter_bytes = packet[:8]
        ciphertext = packet[8:]

        counter = int.from_bytes(
            counter_bytes,
            "big",
        )

        if counter != self._recv_counter:
            raise E2EError(
                "Replay or out-of-order E2E packet"
            )

        nonce = self._recv_prefix + counter_bytes

        try:
            plaintext = self._recv_key.decrypt(
                nonce,
                ciphertext,
                self._aad(
                    self._recv_direction,
                    counter,
                ),
            )

        except (InvalidTag, ValueError) as exc:
            raise E2EError(
                "E2E authentication failed"
            ) from exc

        self._recv_counter += 1

        return plaintext

    def close(self) -> None:

        self._closed = True

        self._send_key = None
        self._recv_key = None

        self._send_prefix = None
        self._recv_prefix = None
