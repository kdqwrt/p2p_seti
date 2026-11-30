
import asyncio
import logging
import secrets
import ssl

from p2p.protocol.codec import ProtocolError, encode_frame
from p2p.protocol.frame import Frame
from p2p.transport.stream_decoder import StreamDecoder

from p2p.crypto.ake import (
    AKEError,
    AKEOptions,
    AKESession,
    client_handshake,
)

from p2p.identity.identity import NodeIdentity
from p2p.identity.tls_peer import verify_tls_peer


logger = logging.getLogger(__name__)


class RpcError(Exception):
    """Ошибка выполнения RPC-запроса."""

class RpcConnectionError(RpcError, OSError):
    """Не удалось установить соединение с узлом."""


class RpcResponseTimeout(RpcError):
    """Истекло время ожидания ответа на RPC."""


def _validate_security_options(
    ssl_context,
    expected_node_id,
    ake_identity,
    ake_options,
):
    if (ake_identity is None) != (ake_options is None):
        raise ValueError(
            "AKE identity and options must be provided together"
        )

    if ssl_context is not None and ake_identity is not None:
        raise ValueError(
            "TLS and AKE modes are mutually exclusive"
        )

    if ssl_context is not None or ake_identity is not None:
        if (
            not isinstance(expected_node_id, bytes)
            or len(expected_node_id) != 32
        ):
            raise ValueError(
                "Expected NodeID is required for secure connection"
            )


async def _send_transport_data(
    writer,
    data: bytes,
    session: AKESession | None,
):
    if session is None:
        writer.write(data)
        await writer.drain()
        return

    chunk_size = session.options.max_message

    for offset in range(0, len(data), chunk_size):
        chunk = data[offset:offset + chunk_size]

        await session.send(writer, chunk)


async def _read_transport_data(
    reader,
    session: AKESession | None,
    *,
    timeout: float | None = None,
):
    if session is None:
        return await reader.read(4096)

    return await session.receive(
        reader,
        timeout=timeout,
    )


async def send_request(
    host: str,
    port: int,
    frame: Frame,
    connect_timeout: float,
    response_timeout: float,
    protocol_version: int,
    max_frame_payload: int,
    local_node_label: str = "stage1-unknown",
    ssl_context: ssl.SSLContext | None = None,
    expected_node_id: bytes | None = None,
    ake_identity: NodeIdentity | None = None,
    ake_options: AKEOptions | None = None,
) -> Frame:
    writer: asyncio.StreamWriter | None = None
    session: AKESession | None = None

    rpc_id = frame.request_id.hex()
    connection_id = secrets.token_hex(8)

    try:
        logger.info(
            "local_node=%s direction=OUT connection_id=%s "
            "rpc_id=%s event=connect_start peer=%s:%d",
            local_node_label,
            connection_id,
            rpc_id,
            host,
            port,
        )

        _validate_security_options(
            ssl_context,
            expected_node_id,
            ake_identity,
            ake_options,
        )

        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(
                    host,
                    port,
                    ssl=ssl_context,
                ),
                timeout=connect_timeout,
            )


        except (TimeoutError, OSError) as exc:

            logger.warning(
                "local_node=%s connection_id=%s "
                "rpc_id=%s event=connect_failed peer=%s:%d",
                local_node_label,
                connection_id,
                rpc_id,
                host,
                port,
            )

            if ake_identity is None:
                raise

            raise RpcConnectionError(
                f"Cannot connect to {host}:{port}"
            ) from exc

        # Аутентификация удалённого узла.
        if ssl_context is not None:
            verify_tls_peer(writer, expected_node_id)

        elif ake_identity is not None:
            session = await client_handshake(
                reader,
                writer,
                ake_identity,
                expected_peer_node_id=expected_node_id,
                options=ake_options,
            )

            logger.info(
                "local_node=%s direction=OUT "
                "connection_id=%s event=ake_peer_authenticated "
                "peer_node_id=%s session_id=%s",
                local_node_label,
                connection_id,
                session.peer_node_id.hex(),
                session.session_id.hex(),
            )

        logger.info(
            "local_node=%s direction=OUT connection_id=%s "
            "rpc_id=%s event=connect_ok peer=%s:%d",
            local_node_label,
            connection_id,
            rpc_id,
            host,
            port,
        )

        data = encode_frame(
            frame,
            expected_version=protocol_version,
            max_payload=max_frame_payload,
        )

        await _send_transport_data(
            writer,
            data,
            session,
        )

        logger.info(
            "local_node=%s direction=OUT connection_id=%s "
            "rpc_id=%s event=frame_sent type=%s payload_size=%d",
            local_node_label,
            connection_id,
            rpc_id,
            frame.message_type.name,
            len(frame.payload),
        )

        decoder = StreamDecoder(
            expected_version=protocol_version,
            max_payload=max_frame_payload,
        )

        deadline = (
            asyncio.get_running_loop().time()
            + response_timeout
        )

        while True:
            try:
                remaining = (
                    deadline
                    - asyncio.get_running_loop().time()
                )

                if remaining <= 0:
                    raise TimeoutError

                data = await asyncio.wait_for(
                    _read_transport_data(
                        reader,
                        session,
                        timeout=remaining,
                    ),
                    timeout=remaining,
                )

            except TimeoutError as exc:
                logger.warning(
                    "local_node=%s direction=IN "
                    "connection_id=%s rpc_id=%s "
                    "event=read_timeout peer=%s:%d",
                    local_node_label,
                    connection_id,
                    rpc_id,
                    host,
                    port,
                )

                raise RpcResponseTimeout(
                    "Timed out waiting for response"
                ) from exc

            if not data:
                logger.warning(
                    "local_node=%s direction=IN "
                    "connection_id=%s rpc_id=%s "
                    "event=connection_closed_before_response "
                    "peer=%s:%d",
                    local_node_label,
                    connection_id,
                    rpc_id,
                    host,
                    port,
                )

                raise RpcError(
                    "Connection closed before response"
                )

            try:
                responses = decoder.feed_data(data)

            except ProtocolError as exc:
                logger.warning(
                    "local_node=%s direction=IN "
                    "connection_id=%s rpc_id=%s "
                    "event=decode_error peer=%s:%d error=%s",
                    local_node_label,
                    connection_id,
                    rpc_id,
                    host,
                    port,
                    exc,
                )

                raise RpcError(
                    f"Invalid response: {exc}"
                ) from exc

            for response in responses:
                response_rpc_id = response.request_id.hex()

                logger.info(
                    "local_node=%s direction=IN "
                    "connection_id=%s rpc_id=%s "
                    "event=frame_received type=%s payload_size=%d",
                    local_node_label,
                    connection_id,
                    response_rpc_id,
                    response.message_type.name,
                    len(response.payload),
                )

                if response.request_id != frame.request_id:
                    logger.warning(
                        "local_node=%s direction=IN "
                        "connection_id=%s rpc_id=%s "
                        "event=correlation_error expected_rpc_id=%s",
                        local_node_label,
                        connection_id,
                        response_rpc_id,
                        rpc_id,
                    )

                    raise RpcError(
                        "Response request_id does not match request"
                    )

                return response

    except AKEError as exc:
        logger.warning(
            "local_node=%s connection_id=%s "
            "rpc_id=%s event=ake_error error=%s",
            local_node_label,
            connection_id,
            rpc_id,
            exc,
        )

        raise RpcError(
            f"AKE connection failed: {exc}"
        ) from exc

    finally:
        if session is not None:
            session.close()

        if writer is not None:
            writer.close()

            try:
                await writer.wait_closed()
            except Exception:
                pass

        logger.info(
            "local_node=%s direction=OUT connection_id=%s "
            "rpc_id=%s event=connection_closed peer=%s:%d",
            local_node_label,
            connection_id,
            rpc_id,
            host,
            port,
        )


async def send_frame(
    host: str,
    port: int,
    frame: Frame,
    connect_timeout: float,
    protocol_version: int,
    max_frame_payload: int,
    local_node_label: str = "stage1-unknown",
    ssl_context: ssl.SSLContext | None = None,
    expected_node_id: bytes | None = None,
    ake_identity: NodeIdentity | None = None,
    ake_options: AKEOptions | None = None,
) -> None:
    writer: asyncio.StreamWriter | None = None
    session: AKESession | None = None

    rpc_id = frame.request_id.hex()
    connection_id = secrets.token_hex(8)

    try:
        _validate_security_options(
            ssl_context,
            expected_node_id,
            ake_identity,
            ake_options,
        )

        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(
                    host,
                    port,
                    ssl=ssl_context,
                ),
                timeout=connect_timeout,
            )

        except (TimeoutError, OSError) as exc:
            logger.warning(
                "local_node=%s connection_id=%s "
                "rpc_id=%s event=connect_failed peer=%s:%d",
                local_node_label,
                connection_id,
                rpc_id,
                host,
                port,
            )

            if ake_identity is None:
                raise

            raise RpcConnectionError(
                f"Cannot connect to {host}:{port}"
            ) from exc

        if ssl_context is not None:
            verify_tls_peer(writer, expected_node_id)

        elif ake_identity is not None:
            session = await client_handshake(
                reader,
                writer,
                ake_identity,
                expected_peer_node_id=expected_node_id,
                options=ake_options,
            )

            logger.info(
                "local_node=%s direction=OUT "
                "connection_id=%s event=ake_peer_authenticated "
                "peer_node_id=%s session_id=%s",
                local_node_label,
                connection_id,
                session.peer_node_id.hex(),
                session.session_id.hex(),
            )

        logger.info(
            "local_node=%s direction=OUT connection_id=%s "
            "rpc_id=%s event=connect_ok peer=%s:%d",
            local_node_label,
            connection_id,
            rpc_id,
            host,
            port,
        )

        data = encode_frame(
            frame,
            expected_version=protocol_version,
            max_payload=max_frame_payload,
        )

        await _send_transport_data(
            writer,
            data,
            session,
        )

        logger.info(
            "local_node=%s direction=OUT connection_id=%s "
            "rpc_id=%s event=frame_sent type=%s payload_size=%d",
            local_node_label,
            connection_id,
            rpc_id,
            frame.message_type.name,
            len(frame.payload),
        )

    except AKEError as exc:
        logger.warning(
            "local_node=%s connection_id=%s "
            "rpc_id=%s event=ake_error error=%s",
            local_node_label,
            connection_id,
            rpc_id,
            exc,
        )

        raise RpcError(
            f"AKE connection failed: {exc}"
        ) from exc

    finally:
        if session is not None:
            session.close()

        if writer is not None:
            writer.close()

            try:
                await writer.wait_closed()
            except Exception:
                pass

        logger.info(
            "local_node=%s direction=OUT connection_id=%s "
            "rpc_id=%s event=connection_closed peer=%s:%d",
            local_node_label,
            connection_id,
            rpc_id,
            host,
            port,
        )
