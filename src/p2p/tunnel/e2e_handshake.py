
from __future__ import annotations

import logging
import math
import time

from enum import Enum

from p2p.identity.identity import (
    NodeIdentity,
    calculate_node_id,
)

from p2p.tunnel.e2e import (
    E2EError,
    E2ESession,
    check_bytes,
    derive_session_material,
)

from p2p.tunnel.e2e_auth import (
    create_hello,
    create_response,
    verify_response,
)

from p2p.tunnel.e2e_confirmation import (
    create_finish,
    verify_finish,
    create_ready,
    verify_ready,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    encode_e2e_message,
    decode_e2e_message,
)

from p2p.tunnel.storage import (
    TunnelStorage,
    TunnelStorageError,
    TunnelRole,
)


logger = logging.getLogger(__name__)


class E2EHandshakeState(str, Enum):

    NEW = "NEW"
    WAIT_RESPONSE = "WAIT_RESPONSE"
    WAIT_FINISH = "WAIT_FINISH"
    WAIT_READY = "WAIT_READY"
    ESTABLISHED = "ESTABLISHED"
    FAILED = "FAILED"
    CLOSED = "CLOSED"


class E2EHandshake:

    def __init__(
        self,
        *,
        identity: NodeIdentity,
        tunnel_id: bytes,
        source_node_id: bytes,
        destination_node_id: bytes,
        peer_public_key: bytes,
        timeout: float = 15.0,
    ) -> None:

        check_bytes(tunnel_id, 16, "TunnelID")
        check_bytes(source_node_id, 32, "source NodeID")
        check_bytes(destination_node_id, 32, "destination NodeID")
        check_bytes(peer_public_key, 32, "peer public key")

        if source_node_id == destination_node_id:
            raise E2EError("Identical E2E endpoints")

        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise E2EError("Invalid handshake timeout")

        if identity.node_id == source_node_id:

            self.is_source = True
            peer_node_id = destination_node_id

        elif identity.node_id == destination_node_id:

            self.is_source = False
            peer_node_id = source_node_id

        else:

            raise E2EError(
                "Local node is not an E2E endpoint"
            )

        if calculate_node_id(peer_public_key) != peer_node_id:
            raise E2EError(
                "Peer public key NodeID mismatch"
            )

        self.identity = identity
        self.tunnel_id = tunnel_id

        self.source_node_id = source_node_id
        self.destination_node_id = destination_node_id

        self.peer_public_key = peer_public_key

        self.timeout = float(timeout)
        self.created_at = time.monotonic()

        self.deadline = (
            self.created_at + self.timeout
        )

        self._state = E2EHandshakeState.NEW

        self._private_key = None
        self._hello = None
        self._material = None
        self._transcript = None
        self._session = None

    @property
    def state(self) -> E2EHandshakeState:

        return self._state

    @property
    def is_established(self) -> bool:

        return (
            self._state == E2EHandshakeState.ESTABLISHED
            and self._session is not None
            and not self._session.closed
        )

    @property
    def session(self) -> E2ESession:

        if not self.is_established:
            raise E2EError(
                "E2E session is not established"
            )

        return self._session

    def _set_state(
        self,
        state: E2EHandshakeState,
    ) -> None:

        previous = self._state

        self._state = state

        logger.info(
            "event=e2e_state_changed "
            "tunnel_id=%s previous=%s state=%s",
            self.tunnel_id.hex(),
            previous.value,
            state.value,
        )

    def _clear_temporary_material(self) -> None:

        self._private_key = None
        self._hello = None
        self._material = None
        self._transcript = None

    def fail(self) -> None:

        if self._state in (
            E2EHandshakeState.CLOSED,
            E2EHandshakeState.FAILED,
        ):
            return

        if self._session is not None:
            self._session.close()
            self._session = None

        self._clear_temporary_material()

        self._set_state(
            E2EHandshakeState.FAILED
        )

    def close(self) -> None:

        if self._state == E2EHandshakeState.CLOSED:
            return

        if self._session is not None:
            self._session.close()
            self._session = None

        self._clear_temporary_material()

        self._set_state(
            E2EHandshakeState.CLOSED
        )

    def expire(
        self,
        now: float | None = None,
    ) -> bool:

        if self._state in (
            E2EHandshakeState.ESTABLISHED,
            E2EHandshakeState.FAILED,
            E2EHandshakeState.CLOSED,
        ):
            return False

        if now is None:
            now = time.monotonic()

        if now >= self.deadline:

            self.fail()

            return True

        return False

    def _check_pending(self) -> None:

        if self.expire():
            raise E2EError(
                "E2E handshake timeout"
            )

        if self._state in (
            E2EHandshakeState.FAILED,
            E2EHandshakeState.CLOSED,
            E2EHandshakeState.ESTABLISHED,
        ):
            raise E2EError(
                "E2E handshake is not pending"
            )

    def _establish(self) -> None:

        if (
            self._material is None
            or self._transcript is None
        ):
            raise E2EError(
                "Missing E2E session material"
            )

        self._session = E2ESession(
            tunnel_id=self.tunnel_id,
            transcript=self._transcript,
            material=self._material,
            is_source=self.is_source,
        )

        self._clear_temporary_material()

        self._set_state(
            E2EHandshakeState.ESTABLISHED
        )

        logger.info(
            "event=e2e_session_established "
            "tunnel_id=%s local_node_id=%s",
            self.tunnel_id.hex(),
            self.identity.node_id.hex(),
        )

    def start(self) -> bytes:

        self._check_pending()

        if not self.is_source:
            raise E2EError(
                "Only source can initiate E2E handshake"
            )

        if self._state != E2EHandshakeState.NEW:
            raise E2EError(
                "E2E handshake already started"
            )

        try:

            private_key, hello = create_hello(
                identity=self.identity,
                tunnel_id=self.tunnel_id,
                destination_node_id=self.destination_node_id,
            )

            encoded = encode_e2e_message(
                E2EMessageType.HELLO,
                hello,
            )

            self._private_key = private_key
            self._hello = hello

            self._set_state(
                E2EHandshakeState.WAIT_RESPONSE
            )

            return encoded

        except E2EError:

            self.fail()

            raise

    def _handle_hello(
        self,
        payload: dict,
    ) -> bytes:

        private_key, response = create_response(
            identity=self.identity,
            hello=payload,
            tunnel_id=self.tunnel_id,
            source_node_id=self.source_node_id,
            source_public_key=self.peer_public_key,
        )

        transcript = response["transcript"]

        material = derive_session_material(
            private_key=private_key,
            peer_public_key=payload["source_ephemeral"],
            transcript=transcript,
        )

        encoded = encode_e2e_message(
            E2EMessageType.RESPONSE,
            response,
        )

        self._transcript = transcript
        self._material = material

        self._set_state(
            E2EHandshakeState.WAIT_FINISH
        )

        return encoded

    def _handle_response(
        self,
        payload: dict,
    ) -> bytes:

        if (
            self._private_key is None
            or self._hello is None
        ):
            raise E2EError(
                "Missing HELLO context"
            )

        transcript = verify_response(
            payload,
            hello=self._hello,
            tunnel_id=self.tunnel_id,
            source_node_id=self.source_node_id,
            destination_node_id=self.destination_node_id,
            destination_public_key=self.peer_public_key,
        )

        material = derive_session_material(
            private_key=self._private_key,
            peer_public_key=payload[
                "destination_ephemeral"
            ],
            transcript=transcript,
        )

        finish = create_finish(
            tunnel_id=self.tunnel_id,
            transcript=transcript,
            material=material,
        )

        encoded = encode_e2e_message(
            E2EMessageType.FINISH,
            finish,
        )

        self._transcript = transcript
        self._material = material

        self._private_key = None
        self._hello = None

        self._set_state(
            E2EHandshakeState.WAIT_READY
        )

        return encoded

    def _handle_finish(
        self,
        payload: dict,
    ) -> bytes:

        verify_finish(
            payload,
            tunnel_id=self.tunnel_id,
            transcript=self._transcript,
            material=self._material,
        )

        ready = create_ready(
            tunnel_id=self.tunnel_id,
            transcript=self._transcript,
            material=self._material,
        )

        encoded = encode_e2e_message(
            E2EMessageType.READY,
            ready,
        )

        self._establish()

        return encoded

    def _handle_ready(
        self,
        payload: dict,
    ) -> None:

        verify_ready(
            payload,
            tunnel_id=self.tunnel_id,
            transcript=self._transcript,
            material=self._material,
        )

        self._establish()

    def handle(
        self,
        data: bytes,
    ) -> bytes | None:

        self._check_pending()

        try:

            message_type, payload = (
                decode_e2e_message(data)
            )

            if payload["tunnel_id"] != self.tunnel_id:
                raise E2EError(
                    "E2E TunnelID mismatch"
                )

            if (
                not self.is_source
                and self._state == E2EHandshakeState.NEW
                and message_type == E2EMessageType.HELLO
            ):
                return self._handle_hello(payload)

            if (
                self.is_source
                and self._state == E2EHandshakeState.WAIT_RESPONSE
                and message_type == E2EMessageType.RESPONSE
            ):
                return self._handle_response(payload)

            if (
                not self.is_source
                and self._state == E2EHandshakeState.WAIT_FINISH
                and message_type == E2EMessageType.FINISH
            ):
                return self._handle_finish(payload)

            if (
                self.is_source
                and self._state == E2EHandshakeState.WAIT_READY
                and message_type == E2EMessageType.READY
            ):
                self._handle_ready(payload)

                return None

            raise E2EError(
                "Unexpected E2E handshake message"
            )

        except E2EError:

            self.fail()

            raise


class E2ESessionManager:

    def __init__(
        self,
        *,
        identity: NodeIdentity,
        storage: TunnelStorage,
        handshake_timeout: float = 15.0,
    ) -> None:

        if storage.local_node_id != identity.node_id:
            raise E2EError(
                "Storage identity mismatch"
            )

        if (
            isinstance(handshake_timeout, bool)
            or not isinstance(
                handshake_timeout,
                (int, float),
            )
            or not math.isfinite(handshake_timeout)
            or handshake_timeout <= 0
        ):
            raise E2EError(
                "Invalid handshake timeout"
            )

        self.identity = identity
        self.storage = storage

        self.handshake_timeout = float(
            handshake_timeout
        )

        self._handshakes: dict[
            bytes,
            E2EHandshake,
        ] = {}

    def __len__(self) -> int:

        return len(self._handshakes)

    def _require_endpoint(
        self,
        tunnel_id: bytes,
    ):

        try:

            entry = self.storage.require_active(
                tunnel_id
            )

        except TunnelStorageError as exc:

            raise E2EError(
                "E2E requires an active tunnel"
            ) from exc

        if entry.role == TunnelRole.RELAY:
            raise E2EError(
                "Relay cannot establish E2E session"
            )

        return entry

    def create(
        self,
        tunnel_id: bytes,
        *,
        peer_public_key: bytes,
    ) -> E2EHandshake:

        entry = self._require_endpoint(
            tunnel_id
        )

        if tunnel_id in self._handshakes:
            raise E2EError(
                "E2E handshake already exists"
            )

        route = entry.tunnel.route

        timeout = min(
            self.handshake_timeout,
            entry.remaining_ttl(),
        )

        handshake = E2EHandshake(
            identity=self.identity,
            tunnel_id=tunnel_id,
            source_node_id=route.source_node_id,
            destination_node_id=route.destination_node_id,
            peer_public_key=peer_public_key,
            timeout=timeout,
        )

        self._handshakes[tunnel_id] = handshake

        return handshake

    def get(
        self,
        tunnel_id: bytes,
    ) -> E2EHandshake | None:

        check_bytes(tunnel_id, 16, "TunnelID")

        return self._handshakes.get(
            tunnel_id
        )

    def require(
        self,
        tunnel_id: bytes,
    ) -> E2EHandshake:

        try:

            self._require_endpoint(tunnel_id)

        except E2EError:

            self.close(tunnel_id)

            raise

        handshake = self.get(tunnel_id)

        if handshake is None:
            raise E2EError(
                "E2E handshake not found"
            )

        handshake.expire()

        return handshake

    def get_session(
        self,
        tunnel_id: bytes,
    ) -> E2ESession:

        handshake = self.require(
            tunnel_id
        )

        return handshake.session

    def is_established(
        self,
        tunnel_id: bytes,
    ) -> bool:

        try:

            self.get_session(tunnel_id)

            return True

        except E2EError:

            return False

    def start(
        self,
        tunnel_id: bytes,
        *,
        peer_public_key: bytes,
    ) -> bytes:

        entry = self._require_endpoint(
            tunnel_id
        )

        if entry.role != TunnelRole.SOURCE:
            raise E2EError(
                "Only source can initiate E2E handshake"
            )

        handshake = self.create(
            tunnel_id,
            peer_public_key=peer_public_key,
        )

        return handshake.start()

    def handle(
        self,
        tunnel_id: bytes,
        data: bytes,
        *,
        peer_public_key: bytes,
    ) -> bytes | None:

        entry = self._require_endpoint(
            tunnel_id
        )

        message_type, payload = (
            decode_e2e_message(data)
        )

        if payload["tunnel_id"] != tunnel_id:
            raise E2EError(
                "E2E TunnelID mismatch"
            )

        if message_type == E2EMessageType.DATA:
            raise E2EError(
                "DATA is not a handshake message"
            )

        handshake = self.get(tunnel_id)

        if handshake is None:

            if (
                entry.role != TunnelRole.DESTINATION
                or message_type != E2EMessageType.HELLO
            ):
                raise E2EError(
                    "Unexpected initial E2E message"
                )

            handshake = self.create(
                tunnel_id,
                peer_public_key=peer_public_key,
            )

        elif handshake.peer_public_key != peer_public_key:

            raise E2EError(
                "E2E peer public key changed"
            )

        return handshake.handle(data)

    def encrypt(
        self,
        tunnel_id: bytes,
        plaintext: bytes,
    ) -> bytes:

        session = self.get_session(
            tunnel_id
        )

        packet = session.encrypt(
            plaintext
        )

        return encode_e2e_message(
            E2EMessageType.DATA,
            {
                "tunnel_id": tunnel_id,
                "packet": packet,
            },
        )

    def decrypt(
        self,
        tunnel_id: bytes,
        data: bytes,
    ) -> bytes:

        session = self.get_session(
            tunnel_id
        )

        message_type, payload = (
            decode_e2e_message(data)
        )

        if message_type != E2EMessageType.DATA:
            raise E2EError(
                "Expected E2E DATA message"
            )

        if payload["tunnel_id"] != tunnel_id:
            raise E2EError(
                "E2E TunnelID mismatch"
            )

        return session.decrypt(
            payload["packet"]
        )

    def fail(
        self,
        tunnel_id: bytes,
    ) -> None:

        handshake = self.get(
            tunnel_id
        )

        if handshake is not None:
            handshake.fail()

    def close(
        self,
        tunnel_id: bytes,
    ) -> None:

        handshake = self.get(
            tunnel_id
        )

        if handshake is not None:
            handshake.close()

    def cleanup(self) -> tuple[bytes, ...]:

        removed = []

        for tunnel_id, handshake in tuple(
            self._handshakes.items()
        ):

            entry = self.storage.get(
                tunnel_id
            )

            if entry is None:

                handshake.close()

                del self._handshakes[tunnel_id]

                removed.append(tunnel_id)

                continue

            if not entry.is_active:

                handshake.close()

                continue

            handshake.expire()

        return tuple(removed)

    def close_all(self) -> None:

        for handshake in self._handshakes.values():

            handshake.close()
