
from __future__ import annotations

import asyncio
import logging

from p2p.tunnel.e2e import E2EError, E2ESession

from p2p.tunnel.e2e_handshake import (
    E2ESessionManager,
)

from p2p.tunnel.e2e_messages import (
    E2EMessageType,
    decode_e2e_message,
)

from p2p.tunnel.data_plane import (
    TunnelDataError,
)

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
)

from p2p.tunnel.storage import (
    LocalTunnelEntry,
    TunnelRole,
)


logger = logging.getLogger(__name__)


class E2ETransport:

    def __init__(
        self,
        *,
        sessions: E2ESessionManager,
        route_provider,
        send,
        deliver,
    ) -> None:

        self.sessions = sessions
        self.route_provider = route_provider
        self.send = send
        self.deliver = deliver

        self._tasks: set[asyncio.Task] = set()

        self._waiters: dict[
            bytes,
            asyncio.Future,
        ] = {}

        self._send_locks: dict[
            bytes,
            asyncio.Lock,
        ] = {}

        self._closed = False

    def _require_endpoint(
        self,
        tunnel_id: bytes,
    ) -> LocalTunnelEntry:

        if self._closed:
            raise E2EError("E2E transport is closed")

        return self.sessions._require_endpoint(
            tunnel_id
        )

    def _peer_public_key(
        self,
        entry: LocalTunnelEntry,
    ) -> bytes:

        selected = self.route_provider(
            entry.tunnel_id
        )

        if selected is None:
            raise E2EError(
                "Confirmed tunnel route not found"
            )

        if selected.route != entry.tunnel.route:
            raise E2EError(
                "E2E route mismatch"
            )

        if entry.role == TunnelRole.SOURCE:

            peer_node_id = (
                entry.tunnel.route.destination_node_id
            )

        else:

            peer_node_id = (
                entry.tunnel.route.source_node_id
            )

        contact = selected.get_contact(
            peer_node_id
        )

        if contact is None:
            raise E2EError(
                "E2E peer contact not found"
            )

        return contact.identity_public_key

    @staticmethod
    def _direction(
        entry: LocalTunnelEntry,
    ) -> str:

        if entry.role == TunnelRole.SOURCE:
            return FORWARD

        if entry.role == TunnelRole.DESTINATION:
            return BACKWARD

        raise E2EError(
            "Relay cannot send E2E messages"
        )

    def _notify(
        self,
        tunnel_id: bytes,
        successful: bool,
    ) -> None:

        waiter = self._waiters.get(
            tunnel_id
        )

        if waiter is not None and not waiter.done():

            waiter.set_result(
                successful
            )

    def _fail(
        self,
        tunnel_id: bytes,
    ) -> None:

        self.sessions.fail(
            tunnel_id
        )

        self._notify(
            tunnel_id,
            False,
        )

        logger.warning(
            "event=e2e_transport_failed "
            "tunnel_id=%s",
            tunnel_id.hex(),
        )

    async def _send_wire(
        self,
        tunnel_id: bytes,
        data: bytes,
    ) -> bytes:

        entry = self._require_endpoint(
            tunnel_id
        )

        return await self.send(
            tunnel_id,
            data,
            direction=self._direction(entry),
        )

    async def _send_handshake_reply(
        self,
        tunnel_id: bytes,
        data: bytes,
    ) -> None:

        try:

            handshake = self.sessions.require(
                tunnel_id
            )

            if handshake.state.value in (
                "FAILED",
                "CLOSED",
            ):
                raise E2EError(
                    "E2E handshake is unavailable"
                )

            await self._send_wire(
                tunnel_id,
                data,
            )

        except asyncio.CancelledError:

            self._fail(tunnel_id)

            raise

        except Exception:

            self._fail(tunnel_id)

            logger.exception(
                "event=e2e_reply_failed "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )

    def _schedule_reply(
        self,
        tunnel_id: bytes,
        data: bytes,
    ) -> None:

        if self._closed:
            raise E2EError(
                "E2E transport is closed"
            )

        task = asyncio.create_task(
            self._send_handshake_reply(
                tunnel_id,
                data,
            )
        )

        self._tasks.add(task)

        task.add_done_callback(
            self._tasks.discard
        )

    async def establish(
        self,
        tunnel_id: bytes,
    ) -> E2ESession:

        entry = self._require_endpoint(
            tunnel_id
        )

        if entry.role != TunnelRole.SOURCE:
            raise E2EError(
                "Only source can initiate E2E handshake"
            )

        if self.sessions.is_established(
            tunnel_id
        ):
            return self.sessions.get_session(
                tunnel_id
            )

        if tunnel_id in self._waiters:
            raise E2EError(
                "E2E handshake is already running"
            )

        peer_public_key = self._peer_public_key(
            entry
        )

        loop = asyncio.get_running_loop()

        waiter = loop.create_future()

        self._waiters[tunnel_id] = waiter

        timeout = min(
            self.sessions.handshake_timeout,
            entry.remaining_ttl(),
        )

        try:

            async with asyncio.timeout(timeout):

                hello = self.sessions.start(
                    tunnel_id,
                    peer_public_key=peer_public_key,
                )

                await self._send_wire(
                    tunnel_id,
                    hello,
                )

                successful = await waiter

                if not successful:
                    raise E2EError(
                        "E2E handshake failed"
                    )

                session = self.sessions.get_session(
                    tunnel_id
                )

                logger.info(
                    "event=e2e_transport_established "
                    "tunnel_id=%s",
                    tunnel_id.hex(),
                )

                return session

        except asyncio.CancelledError:

            self._fail(tunnel_id)

            raise

        except TimeoutError as exc:

            self._fail(tunnel_id)

            raise E2EError(
                "E2E handshake timed out"
            ) from exc

        except Exception:

            self._fail(tunnel_id)

            raise

        finally:

            self._waiters.pop(
                tunnel_id,
                None,
            )

            if not waiter.done():
                waiter.cancel()

    async def handle_data(
        self,
        entry: LocalTunnelEntry,
        payload: dict,
    ) -> bool:

        tunnel_id = entry.tunnel_id

        try:

            current = self._require_endpoint(
                tunnel_id
            )

            if current is not entry:
                return False

            expected_direction = (
                BACKWARD
                if entry.role == TunnelRole.SOURCE
                else FORWARD
            )

            if payload["direction"] != expected_direction:
                return False

            if payload["tunnel_id"] != tunnel_id:
                return False

            data = payload["ciphertext"]

            message_type, decoded = (
                decode_e2e_message(data)
            )

            if decoded["tunnel_id"] != tunnel_id:
                return False

            if message_type == E2EMessageType.DATA:

                plaintext = self.sessions.decrypt(
                    tunnel_id,
                    data,
                )

                accepted = await self.deliver(
                    entry,
                    plaintext,
                )

                if type(accepted) is not bool:
                    raise E2EError(
                        "Invalid E2E delivery result"
                    )

                if not accepted:

                    self._fail(tunnel_id)

                    return False

                self._require_endpoint(
                    tunnel_id
                )

                logger.info(
                    "event=e2e_data_delivered "
                    "tunnel_id=%s size=%d",
                    tunnel_id.hex(),
                    len(plaintext),
                )

                return True

            peer_public_key = self._peer_public_key(
                entry
            )

            reply = self.sessions.handle(
                tunnel_id,
                data,
                peer_public_key=peer_public_key,
            )

            if reply is not None:

                self._schedule_reply(
                    tunnel_id,
                    reply,
                )

            if (
                entry.role == TunnelRole.SOURCE
                and self.sessions.is_established(
                    tunnel_id
                )
            ):

                self._notify(
                    tunnel_id,
                    True,
                )

            return True

        except asyncio.CancelledError:

            self._fail(tunnel_id)

            raise

        except (
            E2EError,
            TunnelDataError,
            KeyError,
            TypeError,
            ValueError,
        ):

            logger.warning(
                "event=e2e_data_rejected "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )

            handshake = self.sessions.get(
                tunnel_id
            )

            if (
                handshake is not None
                and handshake.state.value == "FAILED"
            ):

                self._notify(
                    tunnel_id,
                    False,
                )

            return False

    async def send_data(
        self,
        tunnel_id: bytes,
        plaintext: bytes,
    ) -> bytes:

        self._require_endpoint(
            tunnel_id
        )

        lock = self._send_locks.setdefault(
            tunnel_id,
            asyncio.Lock(),
        )

        async with lock:

            self._require_endpoint(
                tunnel_id
            )

            encrypted = self.sessions.encrypt(
                tunnel_id,
                plaintext,
            )

            try:

                packet_id = await self._send_wire(
                    tunnel_id,
                    encrypted,
                )

                self.sessions.get_session(
                    tunnel_id
                )

            except asyncio.CancelledError:

                self._fail(tunnel_id)

                raise

            except Exception:

                self._fail(tunnel_id)

                raise

            logger.info(
                "event=e2e_data_sent "
                "tunnel_id=%s packet_id=%s size=%d",
                tunnel_id.hex(),
                packet_id.hex(),
                len(plaintext),
            )

            return packet_id

    def cleanup(self) -> None:

        self.sessions.cleanup()

        for tunnel_id in tuple(
            self._waiters
        ):

            handshake = self.sessions.get(
                tunnel_id
            )

            if (
                handshake is None
                or handshake.state.value in (
                    "FAILED",
                    "CLOSED",
                )
            ):

                self._notify(
                    tunnel_id,
                    False,
                )

        for tunnel_id, lock in tuple(
            self._send_locks.items()
        ):

            if (
                self.sessions.storage.get(
                    tunnel_id
                ) is None
                and not lock.locked()
            ):

                self._send_locks.pop(
                    tunnel_id,
                    None,
                )

    async def close(self) -> None:

        self._closed = True

        for tunnel_id in tuple(
            self._waiters
        ):

            self._notify(
                tunnel_id,
                False,
            )

        tasks = tuple(self._tasks)

        for task in tasks:
            task.cancel()

        if tasks:

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self._tasks.clear()

        self.sessions.close_all()
