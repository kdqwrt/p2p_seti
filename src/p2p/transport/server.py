
import asyncio
import logging
import secrets
import ssl

from pathlib import Path
from collections.abc import Callable, Awaitable

from p2p.dht.alias_records import AliasRecord
from p2p.dht.records import NodeRecord
from p2p.identity.tls_peer import (
    TLSPeerError,
    verify_allowed_tls_peer,
)
from p2p.protocol.codec import ProtocolError, encode_frame
from p2p.protocol.contact import Contact
from p2p.protocol.constants import (
    MessageType,
    FLAG_RESPONSE,
    FLAG_ERROR,
)
from p2p.protocol.frame import Frame
from p2p.protocol.messages import encode_error
from p2p.protocol.payload_codec import PayloadError
from p2p.rpc.dispatcher import Dispatcher
from p2p.transport.stream_decoder import StreamDecoder
from p2p.transport.replay_guard import (
    ReplayGuard,
    ReplayStoreError,
)


logger = logging.getLogger(__name__)


class TCPServer:
    def __init__(
        self,
        host: str,
        port: int,
        local_contact: Contact,
        read_timeout: float,
        protocol_version: int,
        max_frame_payload: int,
        local_node_label: str = "stage1-unknown",
        on_ping: Callable[[Contact], None] | None = None,
        on_find_node: Callable[[bytes], list[Contact]] | None = None,
        on_store: Callable[[NodeRecord], Awaitable[bytes]] | None = None,
        on_find_value: Callable[
            [bytes], Awaitable[NodeRecord | None]
        ] | None = None,
        on_store_alias: Callable[
            [AliasRecord], Awaitable[bytes]
        ] | None = None,
        on_find_alias: Callable[
            [str], Awaitable[list[AliasRecord]]
        ] | None = None,
        ssl_context: ssl.SSLContext | None = None,
        allowed_node_ids: set[bytes] | None = None,
        replay_db_path: str | Path | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.read_timeout = read_timeout
        self.protocol_version = protocol_version
        self.max_frame_payload = max_frame_payload
        self.local_node_label = local_node_label

        self._server: asyncio.Server | None = None

        self._dispatcher = Dispatcher(
            local_contact,
            on_ping=on_ping,
            on_find_node=on_find_node,
            on_store=on_store,
            on_find_value=on_find_value,
            on_store_alias=on_store_alias,
            on_find_alias=on_find_alias,
        )

        self.ssl_context = ssl_context

        # В защищённом режиме нельзя работать без
        # постоянного хранилища истории запросов.
        if ssl_context is not None and replay_db_path is None:
            raise ValueError(
                "TLS requires persistent replay_db_path"
            )

        self.replay_guard = (
            ReplayGuard(replay_db_path)
            if ssl_context is not None
            else None
        )

        self.allowed_node_ids = (
            frozenset(allowed_node_ids)
            if allowed_node_ids is not None
            else None
        )

        if self.ssl_context is not None:
            if not self.allowed_node_ids:
                raise ValueError(
                    "TLS server requires authorized NodeIDs"
                )

            if self.ssl_context.verify_mode != ssl.CERT_REQUIRED:
                raise ValueError(
                    "TLS server requires client certificate verification"
                )

            if (
                self.ssl_context.minimum_version
                != ssl.TLSVersion.TLSv1_3
                or self.ssl_context.maximum_version
                != ssl.TLSVersion.TLSv1_3
            ):
                raise ValueError(
                    "TLS server requires TLS 1.3 only"
                )

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_connection,
            self.host,
            self.port,
            ssl=self.ssl_context,
        )

        logger.info(
            "local_node=%s direction=LOCAL connection_id=- "
            "rpc_id=- event=server_started listen=%s:%s",
            self.local_node_label,
            self.host,
            self.port,
        )

    async def serve_forever(self) -> None:
        if self._server is None:
            raise RuntimeError("Server is not started")

        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server is None:
            return

        self._server.close()
        await self._server.wait_closed()

        logger.info(
            "local_node=%s direction=LOCAL connection_id=- "
            "rpc_id=- event=server_stopped listen=%s:%s",
            self.local_node_label,
            self.host,
            self.port,
        )

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer = writer.get_extra_info("peername")

        connection_id = secrets.token_hex(8)

        # Уникальный идентификатор данной TLS-сессии.
        # Используется для журнала и регистрации запроса.
        session_id = secrets.token_bytes(16)

        peer_node_id: bytes | None = None

        if self.ssl_context is not None:
            try:
                peer_node_id = verify_allowed_tls_peer(
                    writer,
                    self.allowed_node_ids,
                )

            except TLSPeerError as exc:
                logger.warning(
                    "event=tls_peer_rejected peer=%s error=%s",
                    peer,
                    exc,
                )

                writer.close()
                await writer.wait_closed()
                return

            logger.info(
                "event=tls_peer_authenticated "
                "peer=%s node_id=%s session_id=%s",
                peer,
                peer_node_id.hex(),
                session_id.hex(),
            )

        logger.info(
            "local_node=%s direction=IN "
            "connection_id=%s rpc_id=- "
            "event=connection_opened peer=%s",
            self.local_node_label,
            connection_id,
            peer,
        )

        decoder = StreamDecoder(
            expected_version=self.protocol_version,
            max_payload=self.max_frame_payload,
        )

        close_reason = "normal"
        frame_deadline: float | None = None

        try:
            while True:
                try:
                    loop = asyncio.get_running_loop()

                    if frame_deadline is None:
                        timeout = self.read_timeout
                    else:
                        timeout = frame_deadline - loop.time()

                        if timeout <= 0:
                            raise TimeoutError

                    data = await asyncio.wait_for(
                        reader.read(4096),
                        timeout=timeout,
                    )

                except TimeoutError:
                    close_reason = "read_timeout"

                    logger.warning(
                        "local_node=%s direction=IN "
                        "connection_id=%s rpc_id=- "
                        "event=read_timeout peer=%s",
                        self.local_node_label,
                        connection_id,
                        peer,
                    )
                    break

                if not data:
                    if decoder.buffered_bytes > 0:
                        close_reason = "disconnect_inside_frame"

                        logger.warning(
                            "local_node=%s direction=IN "
                            "connection_id=%s rpc_id=- "
                            "event=incomplete_frame "
                            "peer=%s buffered_bytes=%d",
                            self.local_node_label,
                            connection_id,
                            peer,
                            decoder.buffered_bytes,
                        )
                    else:
                        close_reason = "peer_disconnected"

                        logger.info(
                            "local_node=%s direction=IN "
                            "connection_id=%s rpc_id=- "
                            "event=peer_disconnected peer=%s",
                            self.local_node_label,
                            connection_id,
                            peer,
                        )
                    break

                try:
                    frames = decoder.feed_data(data)

                except ProtocolError as exc:
                    close_reason = "protocol_error"

                    logger.warning(
                        "local_node=%s direction=IN "
                        "connection_id=%s rpc_id=- "
                        "event=decode_error peer=%s error=%s",
                        self.local_node_label,
                        connection_id,
                        peer,
                        exc,
                    )
                    break

                if decoder.buffered_bytes > 0:
                    if frame_deadline is None:
                        frame_deadline = (
                            asyncio.get_running_loop().time()
                            + self.read_timeout
                        )
                else:
                    frame_deadline = None

                for frame in frames:
                    try:
                        await self._handle_frame(
                            frame,
                            writer,
                            connection_id,
                            peer_node_id=peer_node_id,
                            session_id=session_id,
                        )

                    except PayloadError as exc:
                        close_reason = "invalid_payload"

                        logger.warning(
                            "local_node=%s direction=IN "
                            "connection_id=%s rpc_id=%s "
                            "event=invalid_payload peer=%s error=%s",
                            self.local_node_label,
                            connection_id,
                            frame.request_id.hex(),
                            peer,
                            exc,
                        )

                        await self._send_error(
                            writer=writer,
                            request_frame=frame,
                            code="INVALID_PAYLOAD",
                            message="Payload validation failed",
                            connection_id=connection_id,
                        )
                        return

        finally:
            writer.close()

            try:
                await writer.wait_closed()
            except Exception:
                pass

            logger.info(
                "local_node=%s direction=IN "
                "connection_id=%s rpc_id=- "
                "event=connection_closed peer=%s reason=%s",
                self.local_node_label,
                connection_id,
                peer,
                close_reason,
            )

    async def _handle_frame(
        self,
        frame: Frame,
        writer: asyncio.StreamWriter,
        connection_id: str,
        *,
        peer_node_id: bytes | None = None,
        session_id: bytes | None = None,
    ) -> None:
        rpc_id = frame.request_id.hex()

        logger.info(
            "local_node=%s direction=IN "
            "connection_id=%s rpc_id=%s "
            "event=frame_received type=%s payload_size=%d",
            self.local_node_label,
            connection_id,
            rpc_id,
            frame.message_type.name,
            len(frame.payload),
        )

        # Replay-защита выполняется только для
        # аутентифицированных TLS-соединений.
        if self.replay_guard is not None:
            if peer_node_id is None or session_id is None:
                raise RuntimeError(
                    "Missing authenticated TLS session"
                )

            try:
                first_seen = self.replay_guard.register(
                    peer_node_id=peer_node_id,
                    message_id=frame.request_id,
                    session_id=session_id,
                    message_type=int(frame.message_type),
                    payload=frame.payload,
                )

            except ReplayStoreError:
                logger.exception(
                    "event=replay_store_failure"
                )

                await self._send_error(
                    writer,
                    frame,
                    "REPLAY_STORE_ERROR",
                    "Request cannot be safely processed",
                    connection_id,
                )
                return

            if not first_seen:
                logger.warning(
                    "event=replay_rejected "
                    "session_id=%s peer_node_id=%s message_id=%s",
                    session_id.hex(),
                    peer_node_id.hex(),
                    frame.request_id.hex(),
                )

                await self._send_error(
                    writer,
                    frame,
                    "REPLAY_DETECTED",
                    "Duplicate message_id",
                    connection_id,
                )
                return

        # Прикладное действие выполняется только после
        # успешной регистрации уникального сообщения.
        response = await self._dispatcher.dispatch(
            frame,
            peer_node_id=peer_node_id,
        )

        if response is None:
            return

        data = encode_frame(
            response,
            expected_version=self.protocol_version,
            max_payload=self.max_frame_payload,
        )

        writer.write(data)
        await writer.drain()

        logger.info(
            "local_node=%s direction=OUT "
            "connection_id=%s rpc_id=%s "
            "event=frame_sent type=%s payload_size=%d",
            self.local_node_label,
            connection_id,
            response.request_id.hex(),
            response.message_type.name,
            len(response.payload),
        )

    async def _send_error(
        self,
        writer: asyncio.StreamWriter,
        request_frame: Frame,
        code: str,
        message: str,
        connection_id: str,
    ) -> None:
        error_frame = Frame(
            version=request_frame.version,
            message_type=MessageType.ERROR,
            flags=FLAG_RESPONSE | FLAG_ERROR,
            request_id=request_frame.request_id,
            payload=encode_error(
                code=code,
                message=message,
            ),
        )

        data = encode_frame(
            error_frame,
            expected_version=self.protocol_version,
            max_payload=self.max_frame_payload,
        )

        writer.write(data)
        await writer.drain()

        logger.info(
            "local_node=%s direction=OUT "
            "connection_id=%s rpc_id=%s "
            "event=error_sent code=%s",
            self.local_node_label,
            connection_id,
            request_frame.request_id.hex(),
            code,
        )
