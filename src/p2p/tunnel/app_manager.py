from __future__ import annotations

import asyncio
import logging
import math

from dataclasses import dataclass

from p2p.protocol.constants import MessageType
from p2p.protocol.payload_codec import PayloadError

from p2p.tunnel.app_messages import (
    create_app_message,
    create_app_ack,
    encode_app_message,
    decode_app_message,
    validate_app_ack,
)

from p2p.tunnel.storage import (
    TunnelStorage,
    TunnelStorageError,
    TunnelRole,
    LocalTunnelEntry,
)
from p2p.tunnel.app_storage import (
    ApplicationMessageStorage,
    AppStorageError,
    AppMessageConflictError,
    MessageDirection,
    MessageStatus,
    StoredMessage,
)

logger = logging.getLogger(__name__)


class ApplicationMessageError(RuntimeError):
    """Ошибка прикладного обмена сообщениями."""


class ApplicationAckTimeout(ApplicationMessageError):
    """Истекло время ожидания APP_ACK."""


@dataclass(slots=True)
class PendingMessage:
    tunnel_id: bytes
    message: dict
    future: asyncio.Future

@dataclass(frozen=True, slots=True)
class MessageRetryResult:
    """Результат повторной отправки сообщений."""

    tunnel_id: bytes

    delivered_ids: tuple[bytes, ...]

    failed_ids: tuple[bytes, ...]

    skipped_ids: tuple[bytes, ...]

    @property
    def delivered_count(self) -> int:
        return len(self.delivered_ids)

    @property
    def failed_count(self) -> int:
        return len(self.failed_ids)

    @property
    def skipped_count(self) -> int:
        return len(self.skipped_ids)

    @property
    def all_delivered(self) -> bool:
        return (
            not self.failed_ids
            and not self.skipped_ids
        )

class ApplicationMessageManager:
    """Управляет защищёнными прикладными сообщениями."""

    def __init__(
            self,
            *,
            storage: TunnelStorage,
            send,
            deliver,
            ack_timeout: float = 5.0,
            message_storage: ApplicationMessageStorage | None = None,
    ):
        if (
                isinstance(ack_timeout, bool)
                or not isinstance(ack_timeout, (int, float))
                or not math.isfinite(ack_timeout)
                or ack_timeout <= 0
        ):
            raise ValueError(
                "Invalid application ACK timeout"
            )

        if not callable(send):
            raise TypeError("send must be callable")

        if not callable(deliver):
            raise TypeError("deliver must be callable")

        if (
                message_storage is not None
                and message_storage.local_node_id
                != storage.local_node_id
        ):
            raise ValueError(
                "Application storage identity mismatch"
            )

        self.storage = storage
        self.local_node_id = storage.local_node_id

        self.message_storage = message_storage

        self.send = send
        self.deliver = deliver

        self.ack_timeout = ack_timeout

        self._pending: dict[
            bytes, PendingMessage
        ] = {}

        self._tasks: set[asyncio.Task] = set()

        self._incoming_lock = asyncio.Lock()
        self._retrying_peers: set[bytes] = set()
        self._pending_changed = asyncio.Event()

        self._closed = False

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    def _require_endpoint(
        self,
        tunnel_id: bytes,
    ) -> LocalTunnelEntry:

        if self._closed:
            raise ApplicationMessageError(
                "Application manager is closed"
            )

        try:
            entry = self.storage.require_active(
                tunnel_id
            )

        except TunnelStorageError as exc:
            raise ApplicationMessageError(
                "Active tunnel is required"
            ) from exc

        if entry.role == TunnelRole.RELAY:
            raise ApplicationMessageError(
                "Relay cannot exchange application messages"
            )

        return entry

    def _peer_node_id(
        self,
        entry: LocalTunnelEntry,
    ) -> bytes:

        route = entry.tunnel.route

        if entry.role == TunnelRole.SOURCE:
            return route.destination_node_id

        if entry.role == TunnelRole.DESTINATION:
            return route.source_node_id

        raise ApplicationMessageError(
            "Local node is not a tunnel endpoint"
        )

    def _validate_incoming(
        self,
        entry: LocalTunnelEntry,
        payload: dict,
    ) -> None:

        current = self._require_endpoint(
            entry.tunnel_id
        )

        if current is not entry:
            raise ApplicationMessageError(
                "Tunnel entry has changed"
            )

        if payload["recipient_node_id"] != self.local_node_id:
            raise ApplicationMessageError(
                "Invalid application recipient"
            )

        if payload["sender_node_id"] != self._peer_node_id(entry):
            raise ApplicationMessageError(
                "Invalid application sender"
            )

    async def send_message(
            self,
            tunnel_id: bytes,
            content: bytes,
            *,
            message_id: bytes | None = None,
    ) -> dict:
        """Отправляет сообщение и ожидает APP_ACK."""

        entry = self._require_endpoint(
            tunnel_id
        )

        message = create_app_message(
            sender_node_id=self.local_node_id,
            recipient_node_id=self._peer_node_id(
                entry
            ),
            content=content,
            message_id=message_id,
        )

        message_id = message["message_id"]

        if message_id in self._pending:
            raise ApplicationMessageError(
                "Message is already pending"
            )

        if self.message_storage is not None:
            record, _ = (
                self.message_storage.save_outgoing(
                    message
                )
            )

            # При повторной отправке сохраняем
            # исходный MessageID и timestamp.
            message = record.to_payload()

            self.message_storage.set_outgoing_status(
                message_id,
                MessageStatus.PENDING,
            )

        encoded = encode_app_message(
            MessageType.APP_MESSAGE,
            message,
        )

        future = (
            asyncio.get_running_loop()
            .create_future()
        )

        pending = PendingMessage(
            tunnel_id=tunnel_id,
            message=message,
            future=future,
        )

        self._pending[message_id] = pending
        self._pending_changed.set()

        timeout = min(
            self.ack_timeout,
            entry.remaining_ttl(),
        )

        try:

            async with asyncio.timeout(timeout):

                await self.send(
                    tunnel_id,
                    encoded,
                )

                ack = await future

                if ack is None:
                    raise ApplicationMessageError(
                        "Message delivery interrupted"
                    )

                current = self._require_endpoint(
                    tunnel_id
                )

                if current is not entry:
                    raise ApplicationMessageError(
                        "Tunnel entry has changed"
                    )

                validate_app_ack(
                    message,
                    ack,
                )

                if self.message_storage is not None:
                    self.message_storage.set_outgoing_status(
                        message_id,
                        MessageStatus.DELIVERED,
                    )

                logger.info(
                    "event=app_message_acknowledged "
                    "tunnel_id=%s message_id=%s",
                    tunnel_id.hex(),
                    message_id.hex(),
                )

                return dict(ack)

        except TimeoutError as exc:

            self._mark_unconfirmed(
                message_id
            )

            logger.warning(
                "event=app_ack_timeout "
                "tunnel_id=%s message_id=%s",
                tunnel_id.hex(),
                message_id.hex(),
            )

            raise ApplicationAckTimeout(
                "Application delivery was not confirmed"
            ) from exc

        except asyncio.CancelledError:

            self._mark_unconfirmed(
                message_id
            )

            raise

        except Exception:

            self._mark_unconfirmed(
                message_id
            )

            raise


        finally:
            self._pending.pop(
                message_id,
                None,

            )
            if not future.done():
                future.cancel()
            self._pending_changed.set()

    async def _send_ack(
        self,
        tunnel_id: bytes,
        ack: dict,
    ) -> None:

        try:
            entry = self._require_endpoint(
                tunnel_id
            )

            encoded = encode_app_message(
                MessageType.APP_ACK,
                ack,
            )

            timeout = min(
                self.ack_timeout,
                entry.remaining_ttl(),
            )

            async with asyncio.timeout(timeout):

                await self.send(
                    tunnel_id,
                    encoded,
                )

            logger.info(
                "event=app_ack_sent "
                "tunnel_id=%s message_id=%s",
                tunnel_id.hex(),
                ack["message_id"].hex(),
            )

        except asyncio.CancelledError:
            raise

        except Exception:

            logger.warning(
                "event=app_ack_send_failed "
                "tunnel_id=%s message_id=%s",
                tunnel_id.hex(),
                ack["message_id"].hex(),
            )

    def _schedule_ack(
        self,
        tunnel_id: bytes,
        ack: dict,
    ) -> None:

        if self._closed:
            raise ApplicationMessageError(
                "Application manager is closed"
            )

        task = asyncio.create_task(
            self._send_ack(
                tunnel_id,
                ack,
            )
        )

        self._tasks.add(task)

        task.add_done_callback(
            self._tasks.discard
        )

    def _handle_ack(
        self,
        entry: LocalTunnelEntry,
        ack: dict,
    ) -> bool:

        pending = self._pending.get(
            ack["message_id"]
        )

        if pending is None:

            logger.info(
                "event=app_ack_ignored "
                "reason=unknown_message_id"
            )

            return True

        if pending.tunnel_id != entry.tunnel_id:
            raise ApplicationMessageError(
                "APP_ACK tunnel mismatch"
            )

        validate_app_ack(
            pending.message,
            ack,
        )

        if not pending.future.done():

            pending.future.set_result(
                dict(ack)
            )

        return True

    async def _handle_message(
            self,
            entry: LocalTunnelEntry,
            message: dict,
    ) -> bool:

        async with self._incoming_lock:

            self._validate_incoming(
                entry,
                message,
            )

            if self.message_storage is not None:

                existing = self.message_storage.get(
                    message["sender_node_id"],
                    message["message_id"],
                )

                if existing is not None:

                    if (
                            existing.direction
                            != MessageDirection.INCOMING
                            or existing.to_payload()
                            != message
                    ):
                        raise AppMessageConflictError(
                            "Incoming MessageID conflict"
                        )

                    # Сообщение уже было доставлено.
                    # Повторно вызываем только ACK.

                    ack = create_app_ack(
                        message
                    )

                    self._schedule_ack(
                        entry.tunnel_id,
                        ack,
                    )

                    logger.info(
                        "event=app_message_duplicate "
                        "tunnel_id=%s message_id=%s",
                        entry.tunnel_id.hex(),
                        message["message_id"].hex(),
                    )

                    return True

            accepted = await self.deliver(
                entry,
                dict(message),
            )

            if accepted is not True:
                return False

            self._validate_incoming(
                entry,
                message,
            )

            if self.message_storage is not None:
                self.message_storage.save_incoming(
                    message
                )

            ack = create_app_ack(
                message
            )

            self._schedule_ack(
                entry.tunnel_id,
                ack,
            )

            logger.info(
                "event=app_message_received "
                "tunnel_id=%s message_id=%s size=%d",
                entry.tunnel_id.hex(),
                message["message_id"].hex(),
                len(message["content"]),
            )

            return True


    async def handle_data(
        self,
        entry: LocalTunnelEntry,
        plaintext: bytes,
    ) -> bool:
        """Обрабатывает расшифрованные E2E-данные."""

        try:

            message_type, payload = (
                decode_app_message(
                    plaintext
                )
            )

            self._validate_incoming(
                entry,
                payload,
            )

            if message_type == MessageType.APP_ACK:

                return self._handle_ack(
                    entry,
                    payload,
                )

            if message_type == MessageType.APP_MESSAGE:

                return await self._handle_message(
                    entry,
                    payload,
                )

            return False

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            logger.warning(
                "event=app_message_rejected "
                "tunnel_id=%s error_type=%s",
                entry.tunnel_id.hex(),
                type(exc).__name__,
            )

            return False

    def cleanup(self) -> None:
        """Прерывает ожидание ACK неактивных туннелей."""

        for pending in list(
            self._pending.values()
        ):

            try:
                self._require_endpoint(
                    pending.tunnel_id
                )

            except ApplicationMessageError:

                if not pending.future.done():
                    pending.future.set_result(
                        None
                    )

    async def close(self) -> None:
        """Останавливает прикладной контроллер."""

        self._closed = True

        for pending in list(
            self._pending.values()
        ):

            if not pending.future.done():
                pending.future.set_result(
                    None
                )

        tasks = list(self._tasks)

        for task in tasks:
            task.cancel()

        if tasks:

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

        self._tasks.clear()

    def _mark_unconfirmed(
            self,
            message_id: bytes,
    ) -> None:

        if self.message_storage is None:
            return

        try:

            self.message_storage.set_outgoing_status(
                message_id,
                MessageStatus.UNCONFIRMED,
            )

        except AppStorageError:

            logger.error(
                "event=app_status_update_failed "
                "message_id=%s",
                message_id.hex(),
            )

    def history(
            self,
            *,
            peer_node_id: bytes | None = None,
            direction: MessageDirection | None = None,
            limit: int = 100,
    ) -> tuple[StoredMessage, ...]:

        if self.message_storage is None:
            raise ApplicationMessageError(
                "Application history is unavailable"
            )

        return self.message_storage.history(
            peer_node_id=peer_node_id,
            direction=direction,
            limit=limit,
        )

    def get_retryable_messages(
        self,
        tunnel_id: bytes,
        *,
        limit: int = 100,
    ) -> tuple[StoredMessage, ...]:
        """Получает сообщения для повторной отправки."""

        entry = self._require_endpoint(
            tunnel_id
        )

        if self.message_storage is None:

            raise ApplicationMessageError(
                "Application history is unavailable"
            )

        recipient_node_id = self._peer_node_id(
            entry
        )

        records = self.message_storage.get_unconfirmed(
            recipient_node_id,
            limit=limit,
        )

        return tuple(
            record
            for record in records
            if record.message_id not in self._pending
        )

    async def retry_unconfirmed(
        self,
        tunnel_id: bytes,
        *,
        limit: int = 100,
    ) -> MessageRetryResult:
        """Повторно отправляет неподтверждённые сообщения."""

        entry = self._require_endpoint(
            tunnel_id
        )

        if self.message_storage is None:
            raise ApplicationMessageError(
                "Application history is unavailable"
            )

        peer_node_id = self._peer_node_id(
            entry
        )

        if peer_node_id in self._retrying_peers:
            raise ApplicationMessageError(
                "Message retry is already in progress"
            )

        self._retrying_peers.add(
            peer_node_id
        )

        delivered_ids = []
        failed_ids = []
        skipped_ids = []

        try:

            records = self.get_retryable_messages(
                tunnel_id,
                limit=limit,
            )

            logger.info(
                "event=app_message_retry_started "
                "tunnel_id=%s recipient=%s count=%d",
                tunnel_id.hex(),
                peer_node_id.hex(),
                len(records),
            )

            for index, record in enumerate(records):

                message_id = record.message_id

                current_entry = self.storage.get(
                    tunnel_id
                )

                if (
                    self._closed
                    or current_entry is not entry
                    or not entry.is_active
                ):

                    skipped_ids.extend(
                        item.message_id
                        for item in records[index:]
                    )

                    break

                current = self.message_storage.get(
                    self.local_node_id,
                    message_id,
                )

                if (
                    current is None
                    or current.direction
                    != MessageDirection.OUTGOING
                    or current.recipient_node_id
                    != peer_node_id
                    or current.status
                    != MessageStatus.UNCONFIRMED
                    or message_id in self._pending
                ):

                    skipped_ids.append(
                        message_id
                    )

                    continue

                try:

                    ack = await self.send_message(
                        tunnel_id,
                        current.content,
                        message_id=message_id,
                    )

                    validate_app_ack(
                        current.to_payload(),
                        ack,
                    )

                    delivered_ids.append(
                        message_id
                    )

                    logger.info(
                        "event=app_message_retry_delivered "
                        "tunnel_id=%s message_id=%s",
                        tunnel_id.hex(),
                        message_id.hex(),
                    )

                except asyncio.CancelledError:
                    raise

                except Exception as exc:

                    failed_ids.append(
                        message_id
                    )

                    logger.warning(
                        "event=app_message_retry_failed "
                        "tunnel_id=%s message_id=%s "
                        "error_type=%s",
                        tunnel_id.hex(),
                        message_id.hex(),
                        type(exc).__name__,
                    )

                    # После ошибки защищённой передачи
                    # прекращаем текущую серию отправок.
                    skipped_ids.extend(
                        item.message_id
                        for item in records[index + 1:]
                    )

                    break

            result = MessageRetryResult(
                tunnel_id=tunnel_id,
                delivered_ids=tuple(delivered_ids),
                failed_ids=tuple(failed_ids),
                skipped_ids=tuple(skipped_ids),
            )

            logger.info(
                "event=app_message_retry_completed "
                "tunnel_id=%s delivered=%d "
                "failed=%d skipped=%d",
                tunnel_id.hex(),
                result.delivered_count,
                result.failed_count,
                result.skipped_count,
            )

            return result

        finally:

            self._retrying_peers.discard(
                peer_node_id
            )

    def is_retrying(
        self,
        peer_node_id: bytes,
    ) -> bool:

        return (
            peer_node_id
            in self._retrying_peers
        )

    def has_pending_messages(
        self,
        tunnel_id: bytes,
    ) -> bool:
        """Проверяет наличие незавершённых отправок."""

        return any(
            pending.tunnel_id == tunnel_id
            for pending in self._pending.values()
        )

    async def wait_pending_messages(
        self,
        tunnel_id: bytes,
        *,
        timeout: float | None = None,
    ) -> bool:
        """Ожидает завершения отправок через туннель."""

        if timeout is None:
            timeout = self.ack_timeout

        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError(
                "Invalid pending messages timeout"
            )

        try:
            async with asyncio.timeout(timeout):

                while True:

                    self._pending_changed.clear()

                    if not self.has_pending_messages(
                        tunnel_id
                    ):
                        return True

                    await self._pending_changed.wait()

        except TimeoutError:

            logger.warning(
                "event=app_pending_wait_timeout "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )

            return False

    def has_unconfirmed_messages(
        self,
        recipient_node_id: bytes,
    ) -> bool:
        """Проверяет наличие сообщений для повторной отправки."""

        if self.message_storage is None:
            raise ApplicationMessageError(
                "Application history is unavailable"
            )

        return bool(
            self.message_storage.get_unconfirmed(
                recipient_node_id,
                limit=1,
            )
        )

    async def retry_all_unconfirmed(
        self,
        tunnel_id: bytes,
        *,
        batch_size: int = 100,
        max_batches: int = 10,
    ) -> MessageRetryResult:
        """Повторно отправляет сообщения несколькими порциями."""

        if (
            type(batch_size) is not int
            or not 1 <= batch_size <= 10000
        ):
            raise ValueError(
                "Invalid retry batch size"
            )

        if (
            type(max_batches) is not int
            or max_batches <= 0
        ):
            raise ValueError(
                "Invalid maximum batch count"
            )

        entry = self._require_endpoint(
            tunnel_id
        )

        recipient_node_id = self._peer_node_id(
            entry
        )

        delivered_ids = []
        failed_ids = []
        skipped_ids = []

        for batch_number in range(
            1,
            max_batches + 1,
        ):

            current = self.storage.get(
                tunnel_id
            )

            if (
                self._closed
                or current is not entry
                or not entry.is_active
            ):
                break

            if not self.has_unconfirmed_messages(
                recipient_node_id
            ):
                break

            logger.info(
                "event=app_retry_batch_started "
                "tunnel_id=%s batch=%d",
                tunnel_id.hex(),
                batch_number,
            )

            result = await self.retry_unconfirmed(
                tunnel_id,
                limit=batch_size,
            )

            delivered_ids.extend(
                result.delivered_ids
            )

            failed_ids.extend(
                result.failed_ids
            )

            skipped_ids.extend(
                result.skipped_ids
            )

            # При ошибке передачи прекращаем
            # использование текущего туннеля.
            if result.failed_ids:
                break

            # Защита от бесконечной обработки
            # очереди без прогресса.
            if not result.delivered_ids:
                break

        remaining = self.has_unconfirmed_messages(
            recipient_node_id
        )

        logger.info(
            "event=app_retry_batches_completed "
            "tunnel_id=%s delivered=%d "
            "failed=%d skipped=%d remaining=%s",
            tunnel_id.hex(),
            len(delivered_ids),
            len(failed_ids),
            len(skipped_ids),
            remaining,
        )

        return MessageRetryResult(
            tunnel_id=tunnel_id,
            delivered_ids=tuple(delivered_ids),
            failed_ids=tuple(failed_ids),
            skipped_ids=tuple(skipped_ids),
        )

    def has_pending_for_peer(
        self,
        peer_node_id: bytes,
    ) -> bool:
        """Проверяет незавершённые отправки получателю."""

        return any(
            pending.message["recipient_node_id"]
            == peer_node_id
            for pending in self._pending.values()
        )