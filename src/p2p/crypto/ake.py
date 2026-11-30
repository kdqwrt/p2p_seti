import asyncio
import hashlib
import hmac
import secrets

import msgpack

from cryptography.exceptions import InvalidSignature, InvalidTag
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from p2p.identity.identity import NodeIdentity, calculate_node_id

from dataclasses import dataclass
import math


DOMAIN = b"p2p-ake-v2"
PROTOCOL_VERSION = 2
SESSION_ID_SIZE = 32



@dataclass(frozen=True, slots=True)
class AKEOptions:
    max_packet: int
    max_message: int
    handshake_timeout_ms: int

    def __post_init__(self):
        if (
            type(self.max_packet) is not int
            or not 128 <= self.max_packet <= 65536
        ):
            raise ValueError("Invalid AKE packet limit")

        if (
            type(self.max_message) is not int
            or not 1 <= self.max_message <= 60000
        ):
            raise ValueError("Invalid AKE message limit")

        if self.max_message + 128 > self.max_packet:
            raise ValueError("AKE message exceeds packet limit")

        if (
            type(self.handshake_timeout_ms) is not int
            or self.handshake_timeout_ms <= 0
        ):
            raise ValueError("Invalid AKE handshake timeout")

    @property
    def handshake_timeout(self) -> float:
        return self.handshake_timeout_ms / 1000





class AKEError(Exception):
    """Ошибка аутентификации или защищённого обмена."""


def _check_bytes(value, length):
    if not isinstance(value, bytes) or len(value) != length:
        raise AKEError(f"Expected {length} bytes")
    return value


def _public_x25519(private):
    return private.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )



async def _write_packet(
    writer,
    packet,
    options: AKEOptions,
):
    raw = msgpack.packb(
        packet,
        use_bin_type=True,
    )

    if not raw or len(raw) > options.max_packet:
        raise AKEError("Invalid packet size")

    writer.write(
        len(raw).to_bytes(4, "big") + raw
    )
    await writer.drain()


async def _read_packet(
    reader,
    options: AKEOptions,
    *,
    allow_eof: bool = False,
    timeout: float | None = None,
):
    if timeout is None:
        timeout = options.handshake_timeout

    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not math.isfinite(timeout)
        or timeout <= 0
    ):
        raise ValueError("Invalid AKE read timeout")

    try:
        async with asyncio.timeout(timeout):
            try:
                header = await reader.readexactly(4)

            except asyncio.IncompleteReadError as exc:
                if allow_eof and not exc.partial:
                    return None

                raise

            length = int.from_bytes(header, "big")

            if not 0 < length <= options.max_packet:
                raise AKEError("Invalid packet length")

            raw = await reader.readexactly(length)

            packet = msgpack.unpackb(
                raw,
                raw=False,
            )

            if not isinstance(packet, list):
                raise AKEError("Expected packet list")

            return packet

    except (
        asyncio.TimeoutError,
        asyncio.IncompleteReadError,
        ValueError,
        msgpack.UnpackException,
    ) as exc:
        raise AKEError("Cannot read AKE packet") from exc







def _validate_identity(public_key, expected_node_id):
    _check_bytes(public_key, 32)
    _check_bytes(expected_node_id, 32)

    if calculate_node_id(public_key) != expected_node_id:
        raise AKEError("Peer NodeID mismatch")


def _verify(public_key, signature, data):
    try:
        _check_bytes(signature, 64)

        Ed25519PublicKey.from_public_bytes(
            public_key
        ).verify(signature, data)

    except (InvalidSignature, ValueError, AKEError) as exc:
        raise AKEError("Invalid AKE signature") from exc


def _transcript(
    client_pub,
    server_pub,
    client_eph,
    server_eph,
    client_nonce,
    server_nonce,
    session_id,
):
    """Хэш канонического транскрипта с ролями и NodeID."""

    for value in (
        client_pub,
        server_pub,
        client_eph,
        server_eph,
        client_nonce,
        server_nonce,
        session_id,
    ):
        _check_bytes(value, 32)

    client_node_id = calculate_node_id(client_pub)
    server_node_id = calculate_node_id(server_pub)

    data = msgpack.packb(
        [
            DOMAIN,
            PROTOCOL_VERSION,
            b"client",
            b"server",
            client_node_id,
            server_node_id,
            client_pub,
            server_pub,
            client_eph,
            server_eph,
            client_nonce,
            server_nonce,
            session_id,
        ],
        use_bin_type=True,
    )

    return hashlib.sha256(data).digest()


def _derive(private_eph, peer_eph, transcript):
    try:
        peer_key = X25519PublicKey.from_public_bytes(
            _check_bytes(peer_eph, 32)
        )

        shared = private_eph.exchange(peer_key)

        # Отдельные ключи и префиксы nonce по направлениям.
        material = HKDF(
            algorithm=hashes.SHA256(),
            length=136,
            salt=transcript,
            info=DOMAIN + b"/session-keys",
        ).derive(shared)

        return (
            material[0:32],      # client -> server AES key
            material[32:64],     # server -> client AES key
            material[64:68],     # client nonce prefix
            material[68:72],     # server nonce prefix
            material[72:104],    # client confirmation key
            material[104:136],   # server confirmation key
        )

    except (ValueError, AKEError) as exc:
        raise AKEError("Key agreement failed") from exc


def _proof(key, label, transcript):
    return hmac.digest(
        key,
        DOMAIN + b"/confirm/" + label + transcript,
        "sha256",
    )


class AKESession:

    def __init__(
        self,
        keys,
        transcript,
        is_client,
        session_id,
        options: AKEOptions,
        peer_node_id: bytes | None = None,
    ):
        self.options = options

        self.peer_node_id = (
            _check_bytes(peer_node_id, 32)
            if peer_node_id is not None
            else None
        )

        c_key, s_key, c_prefix, s_prefix, _, _ = keys



        if is_client:
            self._send_key = AESGCM(c_key)
            self._recv_key = AESGCM(s_key)
            self._send_prefix = c_prefix
            self._recv_prefix = s_prefix
            self._send_label = b"C"
            self._recv_label = b"S"
        else:
            self._send_key = AESGCM(s_key)
            self._recv_key = AESGCM(c_key)
            self._send_prefix = s_prefix
            self._recv_prefix = c_prefix
            self._send_label = b"S"
            self._recv_label = b"C"

        self.transcript = transcript
        self.session_id = _check_bytes(
            session_id,
            SESSION_ID_SIZE,
        )

        self._closed = False
        self.send_counter = 0
        self.recv_counter = 0

    def _aad(self, direction, number):
        return (
            DOMAIN
            + b"/data/"
            + direction
            + self.transcript
            + number.to_bytes(8, "big")
        )

    def encrypt(self, plaintext):
        if self._closed:
            raise AKEError("AKE session is closed")

        if not isinstance(plaintext, bytes):
            raise AKEError("Message must be bytes")

        if len(plaintext) > self.options.max_message:
            raise AKEError("Message too large")

        if self.send_counter >= 2**64:
            raise AKEError("Send counter exhausted")

        number = self.send_counter
        self.send_counter += 1

        nonce = (
            self._send_prefix
            + number.to_bytes(8, "big")
        )

        ciphertext = self._send_key.encrypt(
            nonce,
            plaintext,
            self._aad(self._send_label, number),
        )

        return [b"data", number, ciphertext]

    def decrypt(self, packet):
        if self._closed:
            raise AKEError("AKE session is closed")

        if (
            not isinstance(packet, list)
            or len(packet) != 3
            or packet[0] != b"data"
        ):
            raise AKEError("Invalid encrypted packet")

        number = packet[1]
        ciphertext = packet[2]

        if (
            type(number) is not int
            or number != self.recv_counter
        ):
            raise AKEError("Replay or out-of-order message")

        if not isinstance(ciphertext, bytes):
            raise AKEError("Invalid ciphertext")

        if self.recv_counter >= 2**64:
            raise AKEError("Receive counter exhausted")

        nonce = (
            self._recv_prefix
            + number.to_bytes(8, "big")
        )

        try:
            plaintext = self._recv_key.decrypt(
                nonce,
                ciphertext,
                self._aad(self._recv_label, number),
            )

        except (InvalidTag, ValueError) as exc:
            raise AKEError(
                "Message authentication failed"
            ) from exc

        self.recv_counter += 1
        return plaintext

    def close(self):
        """Запрещает работу и освобождает ссылки на ключи.

        Python/cryptography не гарантируют физического
        обнуления внутренних копий ключа в памяти.
        """
        self._closed = True
        self._send_key = None
        self._recv_key = None
        self._send_prefix = None
        self._recv_prefix = None


    async def send(self, writer, message):
        if self._closed:
            raise AKEError("AKE session is closed")

        await _write_packet(
            writer,
            self.encrypt(message),
            self.options,
        )

    async def receive(
            self,
            reader,
            *,
            timeout: float | None = None,
    ):
        if self._closed:
            raise AKEError("AKE session is closed")

        packet = await _read_packet(
            reader,
            self.options,
            allow_eof=True,
            timeout=timeout,
        )

        if packet is None:
            return b""

        plaintext = self.decrypt(packet)

        if len(plaintext) > self.options.max_message:
            raise AKEError("Message too large")

        if not plaintext:
            raise AKEError("Empty AKE data packet")

        return plaintext


async def _client_handshake_impl(
    reader,
    writer,
    identity: NodeIdentity,
    expected_peer_node_id: bytes,
    options: AKEOptions,
):
    _check_bytes(expected_peer_node_id, 32)

    ephemeral = X25519PrivateKey.generate()
    client_eph = _public_x25519(ephemeral)
    client_nonce = secrets.token_bytes(32)
    session_id = secrets.token_bytes(SESSION_ID_SIZE)

    await _write_packet(
        writer,
        [
            b"hello",
            PROTOCOL_VERSION,
            identity.public_key,
            client_eph,
            client_nonce,
            session_id,
        ],
        options,
    )

    response = await _read_packet(reader, options)

    if (
        len(response) != 5
        or response[0] != b"response"
    ):
        raise AKEError("Invalid AKE server response")

    (
        _,
        server_pub,
        server_eph,
        server_nonce,
        signature,
    ) = response

    _validate_identity(
        server_pub,
        expected_peer_node_id,
    )

    _check_bytes(server_eph, 32)
    _check_bytes(server_nonce, 32)

    transcript = _transcript(
        identity.public_key,
        server_pub,
        client_eph,
        server_eph,
        client_nonce,
        server_nonce,
        session_id,
    )

    _verify(
        server_pub,
        signature,
        DOMAIN + b"/server-sign/" + transcript,
    )

    keys = _derive(
        ephemeral,
        server_eph,
        transcript,
    )

    client_signature = identity.sign(
        DOMAIN + b"/client-sign/" + transcript
    )

    await _write_packet(
        writer,
        [
            b"finish",
            client_signature,
            _proof(
                keys[4],
                b"client",
                transcript,
            ),
        ],
        options,
    )

    final = await _read_packet(reader, options)

    if (
        len(final) != 2
        or final[0] != b"ack"
    ):
        raise AKEError("Missing server key confirmation")

    if not hmac.compare_digest(
        _check_bytes(final[1], 32),
        _proof(
            keys[5],
            b"server",
            transcript,
        ),
    ):
        raise AKEError("Invalid server key confirmation")

    return AKESession(
        keys,
        transcript,
        is_client=True,
        session_id=session_id,
        options=options,
        peer_node_id=calculate_node_id(server_pub),
    )


async def _server_handshake_impl(
    reader,
    writer,
    identity: NodeIdentity,
    expected_peer_node_id: bytes | None,
    options: AKEOptions,
):
    if expected_peer_node_id is not None:
        _check_bytes(expected_peer_node_id, 32)

    hello = await _read_packet(reader, options)

    if (
        len(hello) != 6
        or hello[0] != b"hello"
    ):
        raise AKEError("Invalid AKE client hello")

    (
        _,
        version,
        client_pub,
        client_eph,
        client_nonce,
        session_id,
    ) = hello

    if (
        type(version) is not int
        or version != PROTOCOL_VERSION
    ):
        raise AKEError("Unsupported AKE version")

    _check_bytes(
        session_id,
        SESSION_ID_SIZE,
    )

    _check_bytes(client_pub, 32)

    client_node_id = calculate_node_id(client_pub)

    if client_node_id == identity.node_id:
        raise AKEError("Self connection is not allowed")

    if expected_peer_node_id is not None:
        _validate_identity(
            client_pub,
            expected_peer_node_id,
        )

    _check_bytes(client_eph, 32)
    _check_bytes(client_nonce, 32)

    ephemeral = X25519PrivateKey.generate()
    server_eph = _public_x25519(ephemeral)
    server_nonce = secrets.token_bytes(32)

    transcript = _transcript(
        client_pub,
        identity.public_key,
        client_eph,
        server_eph,
        client_nonce,
        server_nonce,
        session_id,
    )

    signature = identity.sign(
        DOMAIN + b"/server-sign/" + transcript
    )


    await _write_packet(
        writer,
        [
            b"response",
            identity.public_key,
            server_eph,
            server_nonce,
            signature,
        ],
        options,
    )


    keys = _derive(
        ephemeral,
        client_eph,
        transcript,
    )

    finish = await _read_packet(reader, options)

    if (
        len(finish) != 3
        or finish[0] != b"finish"
    ):
        raise AKEError("Invalid client finish")

    _verify(
        client_pub,
        finish[1],
        DOMAIN + b"/client-sign/" + transcript,
    )

    if not hmac.compare_digest(
        _check_bytes(finish[2], 32),
        _proof(
            keys[4],
            b"client",
            transcript,
        ),
    ):
        raise AKEError("Invalid client key confirmation")


    await _write_packet(
        writer,
        [
            b"ack",
            _proof(
                keys[5],
                b"server",
                transcript,
            ),
        ],
        options,
    )

    return AKESession(
        keys,
        transcript,
        is_client=False,
        session_id=session_id,
        options=options,
        peer_node_id=client_node_id,
    )



async def client_handshake(
    reader,
    writer,
    identity: NodeIdentity,
    expected_peer_node_id: bytes,
    options: AKEOptions,
):
    try:
        async with asyncio.timeout(options.handshake_timeout):
            return await _client_handshake_impl(
                reader,
                writer,
                identity,
                expected_peer_node_id,
                options,
            )
    except TimeoutError as exc:
        raise AKEError("AKE handshake timeout") from exc


async def server_handshake(
    reader,
    writer,
    identity: NodeIdentity,
    expected_peer_node_id: bytes | None,
    options: AKEOptions,
):
    try:
        async with asyncio.timeout(options.handshake_timeout):
            return await _server_handshake_impl(
                reader,
                writer,
                identity,
                expected_peer_node_id,
                options,
            )
    except TimeoutError as exc:
        raise AKEError("AKE handshake timeout") from exc
