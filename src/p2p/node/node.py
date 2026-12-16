
import logging
import secrets
import time

from p2p.config import NodeConfig
from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    load_or_create_identity,
)
from p2p.protocol.constants import MessageType
from p2p.protocol.contact import Contact, validate_contact
from p2p.protocol.frame import Frame
from p2p.protocol.messages import (
    decode_pong,
    encode_ping,
    encode_find_node_request,
    decode_find_node_response,
)
from p2p.protocol.payload_codec import PayloadError
from p2p.transport.connection import RpcError, send_request
from p2p.transport.server import TCPServer
from p2p.routing.routing_table import RoutingTable
from p2p.routing.lookup import LookupResult, iterative_lookup
from p2p.tunnel.route_selector import (
    RouteSelector,
    SelectedRoute,
    RouteSelectionError,
)
from p2p.tunnel.relay_profiles import RelayProfileStore
from p2p.dht.storage import (
    DHTStorage,
    RecordRollbackError,
    RecordConflictError,
)

from p2p.dht.records import (
    NodeRecord,
    RecordError,
    create_node_record,
    node_record_key,
    validate_node_record,
    MAX_TTL_SECONDS,
    UINT64_MAX,
)

from p2p.dht.alias_replication import (
    AliasReplicationResult,
    replicate_alias,
)

from p2p.dht.replication import ReplicationResult, replicate_record
from p2p.dht.messages import (
    encode_store_request,
    decode_store_response,
    encode_find_value_request,
    decode_find_value_response,
)
from p2p.dht.published_registry import PublishedRecordRegistry
from p2p.dht.maintenance import ReplicaMaintenance
from p2p.dht.alias_maintenance import AliasReplicaMaintenance
import asyncio
import ssl
from p2p.tunnel.relay_rating import calculate_relay_rating

from p2p.dht.alias_storage import AliasStorage
from p2p.dht.alias_records import (
    AliasRecord,
    alias_record_key,
    validate_alias_record,
    create_alias_record,
    ALIAS_MAX_TTL_SECONDS,
)
from p2p.dht.alias_messages import (
    encode_store_alias_request,
    decode_store_alias_response,
    encode_find_alias_request,
    decode_find_alias_response,
)
from p2p.dht.published_alias_registry import PublishedAliasRegistry

from p2p.protocol.constants import FLAG_RESPONSE

from p2p.tunnel.storage import TunnelStorage
from p2p.tunnel.models import Tunnel
from p2p.tunnel.relay import TunnelRelay
from p2p.tunnel.manager import (
    TunnelManager,
    TunnelManagerError,
)
from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)

from p2p.tunnel.data_plane import (
    TunnelDataPlane,
    TunnelDataError,
)

from p2p.tunnel.storage import (
    LocalTunnelEntry,
    TunnelRole,
)

from p2p.tunnel.messages import (
    FORWARD,
    BACKWARD,
)

from p2p.tunnel.e2e import (
    E2EError,
    E2ESession,
)

from p2p.tunnel.e2e_handshake import (
    E2ESessionManager,
)

from p2p.tunnel.e2e_transport import (
    E2ETransport,
)

from p2p.tunnel.app_manager import (
    ApplicationMessageManager,
    ApplicationMessageError,
    ApplicationAckTimeout,
)

from p2p.tunnel.app_storage import (
    ApplicationMessageStorage,
    MessageDirection,
    StoredMessage,
)

from p2p.tunnel.health import (
    TunnelHealthChecker,
    TunnelHealthError,
)

from p2p.tunnel.maintenance import (
    TunnelMaintenance,
    TunnelHealthStatus,
)

from p2p.tunnel.closing import (
    TunnelCloser,
    TunnelCloseError,
)

from p2p.tunnel.models import TunnelState



from p2p.tunnel.switcher import (
    TunnelSwitcher,
    TunnelSwitchResult,
    TunnelSwitchError,
)
from p2p.tunnel.pool import (
    TunnelPool,
    TunnelPoolError,
    TunnelPoolStatus,
)

from p2p.tunnel.pool_controller import (
    TunnelPoolController,
    PoolRefillResult,
)

from p2p.tunnel.recovery import (
    RouteFailureDetector,
    TunnelRecovery,
    TunnelRecoveryController,
    RecoveryAttemptStatus,
    TunnelRecoveryError,
    TunnelRecoveryResult,
)
from collections.abc import Awaitable, Callable
from p2p.file_transfer.manager import (
    FileTransferManager,
    FileTransferResult,
)

from p2p.file_transfer.storage import (
    FileTransferStorage,
)

from p2p.file_transfer.models import (
    FileTransferError,
)

from p2p.file_transfer.messages import (
    FileProtocolError,
    is_file_message,
)

logger = logging.getLogger(__name__)



class Node:
    def __init__(
        self,
        config: NodeConfig,
        *,
        tls_client_context: ssl.SSLContext | None = None,
        tls_server_context: ssl.SSLContext | None = None,
        allowed_node_ids: set[bytes] | None = None,
    ) -> None:
        self.config = config
        self.ake_enabled = config.transport_mode == "ake"

        if self.ake_enabled and (
            tls_client_context is not None
            or tls_server_context is not None
        ):
            raise ValueError(
                "AKE mode must not use TLS contexts"
            )

        self.ake_options = (
            config.get_ake_options()
            if self.ake_enabled
            else None
        )

        self.secure_transport = (
            self.ake_enabled
            or tls_client_context is not None
        )


        # Защищённый режим запрещает запуск без TLS.
        if (
            config.transport_mode == "tls"
            and (
                tls_client_context is None
                or tls_server_context is None
            )
        ):
            raise ValueError(
                "TLS transport mode requires both SSL contexts"
            )


        # Оба TLS-контекста должны задаваться совместно.
        if (tls_client_context is None) != (tls_server_context is None):
            raise ValueError(
                "Client and server TLS contexts must be configured together"
            )

        if tls_client_context is not None:
            if not allowed_node_ids:
                raise ValueError(
                    "TLS requires an authorized peer list"
                )

            if (
                tls_client_context.verify_mode
                != ssl.CERT_REQUIRED
            ):
                raise ValueError(
                    "TLS client must verify certificates"
                )

            for context in (
                tls_client_context,
                tls_server_context,
            ):
                if (
                    context.minimum_version
                    != ssl.TLSVersion.TLSv1_3
                    or context.maximum_version
                    != ssl.TLSVersion.TLSv1_3
                ):
                    raise ValueError(
                        "Only TLS 1.3 is supported"
                    )

        self.tls_client_context = tls_client_context
        self.tls_server_context = tls_server_context

        self.allowed_node_ids = (
            frozenset(allowed_node_ids)
            if allowed_node_ids is not None
            else None
        )



        self.identity = load_or_create_identity(
            config.node_state_dir
        )

        self.local_node_label = self.identity.node_id.hex()[:12]

        self.local_contact = Contact(
            node_id=self.identity.node_id,
            identity_algorithm=IDENTITY_ALGORITHM,
            identity_public_key=self.identity.public_key,
            host=config.listen_host,
            port=config.listen_port,
        )

        validate_contact(self.local_contact)
        self.routing_table = RoutingTable(
            local_node_id=self.identity.node_id,
            k_bucket_size=config.k_bucket_size,
        )

        self.relay_profiles = RelayProfileStore(
            alpha=config.relay_profile_ema_alpha,
            max_profiles=config.relay_profile_max_entries,
            ttl_seconds=config.relay_profile_ttl_seconds,
        )

        self.route_selector = RouteSelector(
            local_contact=self.local_contact,
            lookup=self._lookup_tunnel_candidates,
            ping=self._verify_tunnel_candidate,
            relay_count=config.tunnel_relay_count,
            max_hops=config.tunnel_max_hops,
            alpha=config.alpha,
            selection_timeout=config.tunnel_build_timeout,
            strategy=config.relay_selection_strategy,
            relay_profiles=self.relay_profiles,
            diversity_mode=config.relay_diversity_mode,
        )

        # Общее локальное хранилище туннелей.
        self.tunnel_storage = TunnelStorage(
            local_node_id=self.identity.node_id,
        )
        self.tunnel_relay: TunnelRelay | None = None
        self.tunnel_manager: TunnelManager | None = None
        self.tunnel_data_plane: TunnelDataPlane | None = None
        self._tunnel_delivery_handler = None
        self.e2e_sessions: E2ESessionManager | None = None
        self.e2e_transport: E2ETransport | None = None
        self._e2e_delivery_handler = None
        self.app_manager: ApplicationMessageManager | None = None
        self.app_storage: ApplicationMessageStorage | None = None
        self.file_storage: FileTransferStorage | None = None
        self.file_manager: FileTransferManager | None = None
        self._file_maintenance_task: asyncio.Task | None = None
        self._app_delivery_handler = None
        self.tunnel_health_checker: TunnelHealthChecker | None = None
        self.tunnel_maintenance: TunnelMaintenance | None = None
        self.tunnel_closer: TunnelCloser | None = None
        self._tunnel_maintenance_task: asyncio.Task | None = None
        self.tunnel_failure_detector: RouteFailureDetector | None = None
        self.tunnel_recovery: TunnelRecovery | None = None
        self.tunnel_recovery_controller: TunnelRecoveryController | None = None
        self.tunnel_switcher: TunnelSwitcher | None = None
        self.tunnel_pool: TunnelPool | None = None
        self.tunnel_pool_controller: (
                TunnelPoolController | None
        ) = None
        self._tunnel_pool_tasks: dict[
            bytes, asyncio.Task
        ] = {}
        self._pool_sending_peers: set[bytes] = set()
        self._tunnel_recovery_tasks: dict[bytes, asyncio.Task] = {}
        self._tunnel_recovery_peers: dict[
            bytes, bytes
        ] = {}
        self._app_retry_tasks: dict[
            bytes, asyncio.Task
        ] = {}
        self._app_retry_failures: dict[
            bytes, int
        ] = {}
        self._app_retry_next_at: dict[
            bytes, float
        ] = {}
        self._app_retry_batch_size = 100
        self._app_retry_max_failures = 3

        # Продвинутые туннели доступны только через AKE.
        if self.ake_enabled:
            self.tunnel_relay = TunnelRelay(
                identity=self.identity,
                storage=self.tunnel_storage,
                send=self._send_tunnel_rpc,
                max_hops=config.tunnel_max_hops,
                max_ttl_seconds=config.tunnel_ttl_seconds,
                build_timeout=config.tunnel_build_timeout,
            )

            self.tunnel_manager = TunnelManager(
                identity=self.identity,
                storage=self.tunnel_storage,
                route_selector=self.route_selector,
                send=self._send_tunnel_rpc,
                ttl_seconds=config.tunnel_ttl_seconds,
                build_timeout=config.tunnel_build_timeout,
            )
            self.tunnel_data_plane = TunnelDataPlane(
                storage=self.tunnel_storage,
                route_provider=self._get_tunnel_data_route,
                send=self._send_tunnel_rpc,
                deliver=self._deliver_tunnel_data,
                ack_timeout=config.tunnel_ack_timeout,
            )
            self.e2e_sessions = E2ESessionManager(
                identity=self.identity,
                storage=self.tunnel_storage,
                handshake_timeout=config.tunnel_build_timeout,
            )

            self.e2e_transport = E2ETransport(
                sessions=self.e2e_sessions,
                route_provider=self._get_tunnel_data_route,
                send=self.send_tunnel_data,
                deliver=self._deliver_e2e_data,
            )
            self.app_storage = ApplicationMessageStorage(
                path=f"{config.node_state_dir}/messages.sqlite3",
                local_node_id=self.identity.node_id,
            )
            self.app_storage.recover_pending()

            self.app_manager = ApplicationMessageManager(
                storage=self.tunnel_storage,
                send=self.send_e2e_data,
                deliver=self._deliver_app_message,
                ack_timeout=self.config.tunnel_ack_timeout,
                message_storage=self.app_storage,
            )

            # Sprint 7: file transfer subsystem.
            if config.file_transfer_enabled:
                self.file_storage = FileTransferStorage(
                    node_state_dir=config.node_state_dir,
                    max_file_size=config.file_max_size,
                    max_chunk_size=config.file_chunk_size,
                    max_active_transfers=config.file_max_active_transfers,
                    timeout_seconds=config.file_timeout_seconds,
                )
                self.file_manager = FileTransferManager(
                    storage=self.file_storage,
                    send=self._send_file_e2e,
                    chunk_size=config.file_chunk_size,
                    max_file_size=config.file_max_size,
                    ack_timeout_ms=config.file_ack_timeout_ms,
                    max_retries=config.file_max_retries,
                    max_active_transfers=config.file_max_active_transfers,
                )

            self.tunnel_health_checker = TunnelHealthChecker(
                storage=self.tunnel_storage,
                route_provider=self._get_tunnel_data_route,
                send=self._send_tunnel_rpc,
                timeout=config.tunnel_ack_timeout,
            )

            self.tunnel_maintenance = TunnelMaintenance(
                storage=self.tunnel_storage,
                health_checker=self.tunnel_health_checker,
                failure_threshold=config.tunnel_failure_threshold,
                max_parallel_checks=config.alpha,
            )

            self.tunnel_closer = TunnelCloser(
                storage=self.tunnel_storage,
                route_provider=self._get_tunnel_close_route,
                send=self._send_tunnel_rpc,
                timeout=config.tunnel_ack_timeout,
            )
            self.tunnel_failure_detector = RouteFailureDetector(
                ping=self._verify_tunnel_candidate,
                timeout=config.tunnel_ack_timeout,
                alpha=config.alpha,
            )

            self.tunnel_recovery = TunnelRecovery(
                storage=self.tunnel_storage,
                manager=self.tunnel_manager,
                detector=self.tunnel_failure_detector,
                establish_e2e=self.establish_tunnel_e2e,
                check_e2e=self.is_tunnel_e2e_established,
                close_tunnel=self.close_tunnel,
            )

            self.tunnel_recovery_controller = TunnelRecoveryController(
                recovery=self.tunnel_recovery,
                max_attempts=config.tunnel_rebuild_attempts,
                retry_interval=config.tunnel_health_check_interval,
            )

            self.tunnel_switcher = TunnelSwitcher(
                storage=self.tunnel_storage,
                manager=self.tunnel_manager,
                closer=self.tunnel_closer,
                app_manager=self.app_manager,
                check_e2e=self.is_tunnel_e2e_established,
            )
            self.tunnel_pool = TunnelPool(
                storage=self.tunnel_storage,
                check_e2e=self.is_tunnel_e2e_established,
                target_size=self.config.tunnel_pool_size,
            )

            self.tunnel_pool_controller = TunnelPoolController(
                pool=self.tunnel_pool,
                manager=self.tunnel_manager,
                establish_e2e=self.establish_tunnel_e2e,
                close_tunnel=self.close_tunnel,
                retry_interval=(
                    self.config.tunnel_health_check_interval
                ),
                max_retry_interval=max(
                    60.0,
                    self.config.tunnel_health_check_interval,
                ),
            )


        self._outbound_peers: set[tuple[str, int]] = set()
        self._pending_verifications: set[bytes] = set()
        self._verification_tasks: set[asyncio.Task] = set()

        self.dht_storage = DHTStorage(config.node_state_dir)
        self.alias_storage = AliasStorage(config.node_state_dir)
        self.published_alias_registry = PublishedAliasRegistry(
            config.node_state_dir
        )
        self.published_registry = PublishedRecordRegistry(
            config.node_state_dir
        )




        self.replica_maintenance = ReplicaMaintenance(
            find_value=self.find_value,
            store=self.store_record,
            replication_factor=3,
            required_confirmations=2,
        )

        self.alias_replica_maintenance = AliasReplicaMaintenance(
            find_alias=self.find_alias,
            store_alias=self.store_alias,
            replication_factor=3,
            required_confirmations=2,
        )


        self._maintenance_task: asyncio.Task | None = None
        self._maintenance_interval = 5.0



        self._routing_refresh_task: asyncio.Task | None = None
        self._routing_refresh_interval = 60.0
        self._routing_refresh_lock = asyncio.Lock()


        self._maintenance_lock = asyncio.Lock()
        self._refresh_lock = asyncio.Lock()
        self._alias_maintenance_lock = asyncio.Lock()
        self._alias_refresh_lock = asyncio.Lock()

        self.server = TCPServer(
            host=config.listen_host,
            port=config.listen_port,
            local_contact=self.local_contact,
            read_timeout=config.read_timeout_ms / 1000,
            protocol_version=config.protocol_version,
            max_frame_payload=config.max_frame_payload,
            local_node_label=self.local_node_label,
            on_ping=self._on_incoming_ping,
            on_find_node=self._find_closest_contacts,
            on_store=self.dht_storage.put,
            on_find_value=self.dht_storage.get,
            on_store_alias=self.alias_storage.put,
            on_find_alias=self.alias_storage.get_all,
            ssl_context=self.tls_server_context,
            allowed_node_ids=self.allowed_node_ids,
            replay_db_path=f"{config.node_state_dir}/replay.sqlite3",
            ake_identity=(
                self.identity
                if self.ake_enabled
                else None
            ),
            ake_options=self.ake_options,
            on_tunnel_build=(
                self.tunnel_relay.handle_build
                if self.tunnel_relay is not None
                else None
            ),
            on_tunnel_commit=(
                self.tunnel_relay.handle_commit
                if self.tunnel_relay is not None
                else None
            ),
            on_tunnel_data=(
                self.tunnel_data_plane.handle_data
                if self.tunnel_data_plane is not None
                else None
            ),

            on_tunnel_health=(
                self.tunnel_health_checker.handle_check
                if self.tunnel_health_checker is not None
                else None
            ),

            on_tunnel_close=(
                self.tunnel_closer.handle_close
                if self.tunnel_closer is not None
                else None
            ),
        )

    async def _send_rpc(
            self,
            contact: Contact,
            frame: Frame,
            *,
            response_timeout: float | None = None,
    ) -> Frame:

        validate_contact(contact)

        if (
                self.secure_transport
                and self.allowed_node_ids is not None
        ):
            if contact.node_id not in self.allowed_node_ids:
                raise RpcError(
                    "Destination NodeID is not authorized"
                )

        if response_timeout is None:
            response_timeout = self.config.ping_timeout

        return await send_request(
            host=contact.host,
            port=contact.port,
            frame=frame,
            connect_timeout=self.config.connect_timeout,
            response_timeout=response_timeout,
            protocol_version=self.config.protocol_version,
            max_frame_payload=self.config.max_frame_payload,
            local_node_label=self.local_node_label,
            ssl_context=self.tls_client_context,
            expected_node_id=(
                contact.node_id
                if self.secure_transport
                else None
            ),
            ake_identity=(
                self.identity
                if self.ake_enabled
                else None
            ),
            ake_options=self.ake_options,
        )

    async def _send_tunnel_rpc(
        self,
        contact: Contact,
        message_type: MessageType,
        payload: dict,
    ) -> tuple[MessageType, dict]:
        """Отправляет туннельный RPC через AKE."""

        if not self.ake_enabled:
            raise RpcError(
                "Tunnel RPC requires AKE transport"
            )

        expected_responses = {
            MessageType.TUNNEL_BUILD: (
                MessageType.TUNNEL_BUILD_OK,
                MessageType.TUNNEL_BUILD_FAIL,
            ),

            MessageType.TUNNEL_COMMIT: (
                MessageType.TUNNEL_COMMIT_OK,
                MessageType.TUNNEL_BUILD_FAIL,
            ),

            MessageType.TUNNEL_DATA: (
                MessageType.TUNNEL_ACK,
            ),
            MessageType.TUNNEL_HEALTH_CHECK: (
                MessageType.TUNNEL_HEALTH_ACK,
            ),

            MessageType.TUNNEL_CLOSE: (
                MessageType.TUNNEL_CLOSE_ACK,
            ),
        }

        if message_type not in expected_responses:
            raise RpcError(
                "Unsupported tunnel RPC request"
            )

        validate_contact(contact)

        if contact.node_id == self.identity.node_id:
            raise RpcError(
                "Cannot send tunnel RPC to local node"
            )

        request_id = secrets.token_bytes(16)

        request = Frame(
            version=self.config.protocol_version,
            message_type=message_type,
            flags=0,
            request_id=request_id,
            payload=encode_tunnel_message(
                message_type,
                payload,
            ),
        )

        logger.info(
            "local_node=%s event=tunnel_rpc_sent "
            "peer_node_id=%s message_type=%s "
            "tunnel_id=%s rpc_id=%s",
            self.local_node_label,
            contact.node_id.hex(),
            message_type.name,
            payload["tunnel_id"].hex(),
            request_id.hex(),
        )

        response_timeout = (
            self.config.tunnel_ack_timeout
            if message_type in {
                MessageType.TUNNEL_DATA,
                MessageType.TUNNEL_HEALTH_CHECK,
                MessageType.TUNNEL_CLOSE,
            }
            else self.config.tunnel_build_timeout
        )

        response = await self._send_rpc(
            contact=contact,
            frame=request,
            response_timeout=response_timeout,
        )

        if response.request_id != request_id:
            raise RpcError(
                "Tunnel RPC request_id mismatch"
            )

        if response.flags != FLAG_RESPONSE:
            raise RpcError(
                "Invalid tunnel RPC response flags"
            )

        if (
            response.message_type
            not in expected_responses[message_type]
        ):
            raise RpcError(
                "Unexpected tunnel RPC response: "
                f"{response.message_type.name}"
            )

        try:
            result = decode_tunnel_message(
                response.message_type,
                response.payload,
            )

        except PayloadError as exc:
            raise RpcError(
                "Invalid tunnel RPC response payload"
            ) from exc

        if result["tunnel_id"] != payload["tunnel_id"]:
            raise RpcError(
                "Tunnel RPC TunnelID mismatch"
            )

        if message_type == MessageType.TUNNEL_DATA:
            if result["packet_id"] != payload["packet_id"]:
                raise RpcError(
                    "Tunnel RPC PacketID mismatch"
                )

        if message_type == MessageType.TUNNEL_HEALTH_CHECK:
            if result["probe_id"] != payload["probe_id"]:
                raise RpcError(
                    "Tunnel RPC ProbeID mismatch"
                )

        logger.info(
            "local_node=%s event=tunnel_rpc_received "
            "peer_node_id=%s message_type=%s "
            "tunnel_id=%s rpc_id=%s",
            self.local_node_label,
            contact.node_id.hex(),
            response.message_type.name,
            result["tunnel_id"].hex(),
            request_id.hex(),
        )

        return response.message_type, result



    async def start(self) -> None:

        await self.dht_storage.load()
        await self.alias_storage.load()
        await self.published_registry.load()
        await self.published_alias_registry.load()
        await self.server.start()


        logger.info(
            "local_node=%s direction=LOCAL connection_id=- "
            "rpc_id=- event=node_started listen=%s:%d",
            self.local_node_label,
            self.config.listen_host,
            self.config.listen_port,
        )

        logger.info(
            "State directory: %s",
            self.config.node_state_dir,
        )

        logger.info(
            "Identity algorithm=%s NodeID=%s",
            IDENTITY_ALGORITHM,
            self.identity.node_id.hex(),
        )

        logger.info(
            "Protocol version=%d max_payload=%d K=%d alpha=%d",
            self.config.protocol_version,
            self.config.max_frame_payload,
            self.config.k_bucket_size,
            self.config.alpha,
        )

        logger.info(
            "local_node=%s event=transport_mode mode=%s",
            self.local_node_label,
            self.config.transport_mode,
        )
        await self._bootstrap()


        if self._maintenance_task is None or self._maintenance_task.done():
            self._maintenance_task = asyncio.create_task(
                self._maintenance_loop(),
                name=f"maintenance-{self.local_node_label}",
            )


        # Независимый периодический рефреш маршрутизации.
        if (
            self._routing_refresh_task is None
            or self._routing_refresh_task.done()
        ):
            self._routing_refresh_task = asyncio.create_task(
                self._routing_refresh_loop(),
                name=f"routing-refresh-{self.local_node_label}",
            )

        if self.tunnel_maintenance is not None:

            if (
                    self._tunnel_maintenance_task is None
                    or self._tunnel_maintenance_task.done()
            ):
                self._tunnel_maintenance_task = asyncio.create_task(
                    self._tunnel_maintenance_loop(),
                    name=(
                        f"tunnel-maintenance-"
                        f"{self.local_node_label}"
                    ),
                )
        # Sprint 7: file maintenance.

        if self.file_manager is not None:

            if (
                self._file_maintenance_task is None

                or self._file_maintenance_task.done()
            ):

                self._file_maintenance_task = (
                    asyncio.create_task(
                        self._file_maintenance_loop(),

                        name=(
                            "file-maintenance-"
                            f"{self.local_node_label}"
                        ),
                    )
                )


    async def run(self) -> None:

        await self.server.serve_forever()

    async def stop(self) -> None:
        # Sprint 7: stop file maintenance.

        if self._file_maintenance_task is not None:

            self._file_maintenance_task.cancel()

            await asyncio.gather(
                self._file_maintenance_task,
                return_exceptions=True,
            )

            self._file_maintenance_task = None

        if self.file_manager is not None:

            await self.file_manager.close()


        if self._tunnel_maintenance_task is not None:
            self._tunnel_maintenance_task.cancel()

            await asyncio.gather(
                self._tunnel_maintenance_task,
                return_exceptions=True,
            )

            self._tunnel_maintenance_task = None

            # Останавливаем фоновые задачи пополнения пулов.
            pool_tasks = tuple(
                self._tunnel_pool_tasks.values()
            )

            for task in pool_tasks:
                task.cancel()

            if pool_tasks:
                await asyncio.gather(
                    *pool_tasks,
                    return_exceptions=True,
                )

            self._tunnel_pool_tasks.clear()

        # Останавливаем фоновые задачи восстановления.
        recovery_tasks = tuple(
            self._tunnel_recovery_tasks.values()
        )

        for task in recovery_tasks:
            task.cancel()

        if recovery_tasks:
            await asyncio.gather(
                *recovery_tasks,
                return_exceptions=True,
            )

        self._tunnel_recovery_tasks.clear()
        self._tunnel_recovery_peers.clear()

        # Останавливаем фоновые повторные отправки.

        retry_tasks = tuple(
            self._app_retry_tasks.values()
        )

        for task in retry_tasks:
            task.cancel()

        if retry_tasks:

            await asyncio.gather(
                *retry_tasks,
                return_exceptions=True,
            )

        self._app_retry_tasks.clear()

        self._app_retry_failures.clear()

        self._app_retry_next_at.clear()


        # Останавливаем независимый рефреш маршрутизации.
        if self._routing_refresh_task is not None:
            self._routing_refresh_task.cancel()

            await asyncio.gather(
                self._routing_refresh_task,
                return_exceptions=True,
            )

            self._routing_refresh_task = None


        if self._maintenance_task is not None:
            self._maintenance_task.cancel()

            await asyncio.gather(
                self._maintenance_task,
                return_exceptions=True,
            )

            self._maintenance_task = None

        for task in self._verification_tasks:
            task.cancel()

        if self._verification_tasks:
            await asyncio.gather(
                *self._verification_tasks,
                return_exceptions=True,
            )

        if self.app_manager is not None:
            await self.app_manager.close()

        if self.e2e_transport is not None:
            await self.e2e_transport.close()
        await self.server.stop()

        logger.info(
            "local_node=%s direction=LOCAL connection_id=- "
            "rpc_id=- event=node_stopped",
            self.local_node_label,
        )



    def _find_closest_contacts(
        self,
        target_node_id: bytes,
    ) -> list[Contact]:


        contacts = self.routing_table.closest(
            target_node_id,
            limit=self.config.k_bucket_size,
        )

        logger.info(
            "local_node=%s event=find_node_request "
            "target_node_id=%s contacts_count=%d",
            self.local_node_label,
            target_node_id.hex(),
            len(contacts),
        )

        return contacts


    def _on_incoming_ping(self, contact: Contact) -> None:


        if contact.node_id == self.identity.node_id:
            return

        if self.routing_table.get_contact(contact.node_id) is not None:
            return

        if contact.node_id in self._pending_verifications:
            return

        self._pending_verifications.add(contact.node_id)

        task = asyncio.create_task(
            self._verify_incoming_contact(contact)
        )

        self._verification_tasks.add(task)
        task.add_done_callback(self._verification_tasks.discard)

    async def _verify_incoming_contact(
        self,
        contact: Contact,
    ) -> None:


        try:
            await self.ping(
                host=contact.host,
                port=contact.port,
                expected_node_id=contact.node_id,
            )

            logger.info(
                "local_node=%s event=incoming_peer_verified "
                "peer_node_id=%s routing_size=%d",
                self.local_node_label,
                contact.node_id.hex(),
                self.routing_table.size(),
            )

        except (OSError, RpcError) as exc:
            logger.warning(
                "local_node=%s event=incoming_peer_rejected "
                "peer_node_id=%s error=%s",
                self.local_node_label,
                contact.node_id.hex(),
                exc,
            )

        finally:
            self._pending_verifications.discard(contact.node_id)




    async def ping(
        self,
        host: str,
        port: int,
        *,
        update_routing: bool = True,
        expected_node_id: bytes | None = None,
    ) -> float:

        # Для защищённого транспорта необходимо
        # заранее знать ожидаемый NodeID адресата.
        if self.secure_transport:
            if (
                not isinstance(expected_node_id, bytes)
                or len(expected_node_id) != 32
            ):
                raise RpcError(
                    "Expected NodeID is required for secure PING"
                )

            if (
                self.allowed_node_ids is not None
                and expected_node_id not in self.allowed_node_ids
            ):
                raise RpcError(
                    "Destination NodeID is not authorized"
                )

        request_id = secrets.token_bytes(16)
        timestamp_ms = int(time.time() * 1000)

        payload = encode_ping(
            sender=self.local_contact,
            timestamp_ms=timestamp_ms,
        )

        request = Frame(
            version=self.config.protocol_version,
            message_type=MessageType.PING,
            flags=0,
            request_id=request_id,
            payload=payload,
        )

        started = time.perf_counter()

        self._outbound_peers.add((host, port))

        response = await send_request(
            host=host,
            port=port,
            frame=request,
            connect_timeout=self.config.connect_timeout,
            response_timeout=self.config.ping_timeout,
            protocol_version=self.config.protocol_version,
            max_frame_payload=self.config.max_frame_payload,
            local_node_label=self.local_node_label,
            ssl_context=self.tls_client_context,
            expected_node_id=(
                expected_node_id
                if self.secure_transport
                else None
            ),
            ake_identity=(
                self.identity
                if self.ake_enabled
                else None
            ),
            ake_options=self.ake_options,
        )

        elapsed_ms = (time.perf_counter() - started) * 1000

        if response.message_type != MessageType.PONG:
            raise RpcError(
                "Expected PONG, "
                f"received {response.message_type.name}"
            )

        try:
            pong = decode_pong(response.payload)

        except PayloadError as exc:
            raise RpcError(
                f"Invalid PONG payload: {exc}"
            ) from exc

        if pong["ping_timestamp_ms"] != timestamp_ms:
            raise RpcError(
                "PONG contains unexpected ping_timestamp_ms"
            )

        try:
            remote_contact = pong["responder"]
            validate_contact(remote_contact)

        except (PayloadError, KeyError, TypeError) as exc:
            raise RpcError(
                f"Invalid responder contact: {exc}"
            ) from exc

        if remote_contact.identity_algorithm != IDENTITY_ALGORITHM:
            raise RpcError("Responder must use Ed25519")

        if remote_contact.host != host or remote_contact.port != port:
            raise RpcError("PONG responder endpoint mismatch")

        if remote_contact.node_id == self.identity.node_id:
            raise RpcError("Cannot add local node as remote peer")

        if (
            expected_node_id is not None
            and remote_contact.node_id != expected_node_id
        ):
            raise RpcError("Unexpected responder NodeID")

        if update_routing:

            async def ping_old_contact(contact: Contact) -> bool:
                try:
                    await self.ping(
                        host=contact.host,
                        port=contact.port,
                        update_routing=False,
                        expected_node_id=contact.node_id,
                    )

                    return True

                except (OSError, RpcError):
                    return False

            added = await self.routing_table.add_contact(
                remote_contact,
                ping_old_contact,
                verified=True,
            )

            logger.info(
                "local_node=%s event=routing_contact_observed "
                "peer_node_id=%s added=%s routing_size=%d",
                self.local_node_label,
                remote_contact.node_id.hex(),
                added,
                self.routing_table.size(),
            )

        logger.info(
            "local_node=%s direction=RPC connection_id=- "
            "rpc_id=%s event=ping_success peer=%s:%d rtt_ms=%.2f",
            self.local_node_label,
            request_id.hex(),
            host,
            port,
            elapsed_ms,
        )

        return elapsed_ms




    async def find_node(
        self,
        contact: Contact,
        target_node_id: bytes,
    ) -> list[Contact]:


        validate_contact(contact)

        if not isinstance(target_node_id, bytes) or len(target_node_id) != 32:
            raise ValueError("target_node_id must be 32 bytes")

        request_id = secrets.token_bytes(16)

        request = Frame(
            version=self.config.protocol_version,
            message_type=MessageType.FIND_NODE_REQUEST,
            flags=0,
            request_id=request_id,
            payload=encode_find_node_request(
                sender=self.local_contact,
                target_node_id=target_node_id,
            ),
        )


        response = await self._send_rpc(
            contact=contact,
            frame=request,
        )


        if response.request_id != request_id:
            raise RpcError("FIND_NODE request_id mismatch")

        if response.message_type != MessageType.FIND_NODE_RESPONSE:
            raise RpcError(
                f"Expected FIND_NODE_RESPONSE, "
                f"received {response.message_type.name}"
            )

        try:
            result = decode_find_node_response(response.payload)

            responder = result["responder"]
            validate_contact(responder)

            if responder.node_id != contact.node_id:
                raise RpcError("Unexpected responder NodeID")

            if (
                responder.host != contact.host
                or responder.port != contact.port
            ):
                raise RpcError("Responder endpoint mismatch")

            if result["target_node_id"] != target_node_id:
                raise RpcError("FIND_NODE target mismatch")

            contacts = result["contacts"]

            if len(contacts) > self.config.k_bucket_size:
                raise RpcError("Too many contacts in FIND_NODE response")

            seen = set()
            previous_distance = -1

            for candidate in contacts:
                validate_contact(candidate)

                if candidate.node_id == self.identity.node_id:
                    continue

                if candidate.node_id in seen:
                    raise RpcError("Duplicate contact in response")

                seen.add(candidate.node_id)

                distance = int.from_bytes(
                    bytes(
                        a ^ b
                        for a, b in zip(
                            candidate.node_id,
                            target_node_id,
                        )
                    ),
                    "big",
                )

                if distance < previous_distance:
                    raise RpcError("Contacts are not XOR-sorted")

                previous_distance = distance

        except (PayloadError, ValueError, TypeError, KeyError) as exc:
            raise RpcError(
                f"Invalid FIND_NODE response: {exc}"
            ) from exc

        logger.info(
            "local_node=%s event=find_node_success "
            "peer_node_id=%s target_node_id=%s contacts_count=%d",
            self.local_node_label,
            contact.node_id.hex(),
            target_node_id.hex(),
            len(contacts),
        )

        contacts = [
            candidate
            for candidate in contacts
            if candidate.node_id != self.identity.node_id
        ]

        return contacts



    async def store_record(
        self,
        contact: Contact,
        record: NodeRecord,
    ) -> bool:


        validate_contact(contact)
        validate_node_record(record)

        key = node_record_key(record.node_id)
        request_id = secrets.token_bytes(16)

        request = Frame(
            version=self.config.protocol_version,
            message_type=MessageType.STORE_REQUEST,
            flags=0,
            request_id=request_id,
            payload=encode_store_request(key, record),
        )

        response = await self._send_rpc(
            contact=contact,
            frame=request,
        )

        if response.request_id != request_id:
            raise RpcError("STORE request_id mismatch")

        if response.message_type != MessageType.STORE_RESPONSE:
            raise RpcError(
                f"Expected STORE_RESPONSE, "
                f"received {response.message_type.name}"
            )

        try:
            result = decode_store_response(response.payload)
        except PayloadError as exc:
            raise RpcError(
                f"Invalid STORE response: {exc}"
            ) from exc

        if result["key"] != key:
            raise RpcError("STORE response key mismatch")

        if not result["stored"]:
            raise RpcError("Remote node did not store the record")

        logger.info(
            "local_node=%s event=dht_store_success "
            "peer_node_id=%s key=%s",
            self.local_node_label,
            contact.node_id.hex(),
            key.hex(),
        )

        return True

    async def find_value(
            self,
            contact: Contact,
            key: bytes,
            *,
            return_contacts: bool = False,
    ) -> NodeRecord | None | tuple[NodeRecord | None, list[Contact]]:


        validate_contact(contact)

        if not isinstance(key, bytes) or len(key) != 32:
            raise ValueError("DHT key must be exactly 32 bytes")

        request_id = secrets.token_bytes(16)

        request = Frame(
            version=self.config.protocol_version,
            message_type=MessageType.FIND_VALUE_REQUEST,
            flags=0,
            request_id=request_id,
            payload=encode_find_value_request(key),
        )

        response = await self._send_rpc(
            contact=contact,
            frame=request,
        )

        if response.request_id != request_id:
            raise RpcError("FIND_VALUE request_id mismatch")

        if response.message_type != MessageType.FIND_VALUE_RESPONSE:
            raise RpcError(
                f"Expected FIND_VALUE_RESPONSE, "
                f"received {response.message_type.name}"
            )

        try:
            result = decode_find_value_response(response.payload)
        except PayloadError as exc:
            raise RpcError(
                f"Invalid FIND_VALUE response: {exc}"
            ) from exc

        if result["key"] != key:
            raise RpcError("FIND_VALUE response key mismatch")

        record = result["record"]
        contacts = result.get("contacts", [])

        if record is not None:
            if node_record_key(record.node_id) != key:
                raise RpcError("FIND_VALUE returned incorrect record key")

        logger.info(
            "local_node=%s event=dht_find_value "
            "peer_node_id=%s key=%s found=%s",
            self.local_node_label,
            contact.node_id.hex(),
            key.hex(),
            record is not None,
        )

        if return_contacts:
            return record, contacts

        return record



    async def publish_record(
        self,
        record: NodeRecord,
    ) -> ReplicationResult:


        validate_node_record(record)

        key = node_record_key(record.node_id)

        replication_factor = 3
        required_confirmations = 2


        lookup = await self.lookup_node(
            key,
            candidate_limit=max(
                self.config.k_bucket_size,
                replication_factor + 2,
            ),
        )

        result = await replicate_record(
            record=record,
            contacts=lookup.closest_contacts,
            store=self.store_record,
            replication_factor=replication_factor,
            required_confirmations=required_confirmations,
        )

        if result.successful:
            registered = await self.published_registry.add(record)

            if not registered:
                logger.warning(
                    "local_node=%s event=published_record_not_registered "
                    "key=%s sequence_number=%d",
                    self.local_node_label,
                    key.hex(),
                    record.sequence_number,
                )

        logger.info(
            "local_node=%s event=dht_replication "
            "key=%s attempted=%d confirmed=%d "
            "required=%d successful=%s "
            "fully_replicated=%s",
            self.local_node_label,
            key.hex(),
            result.attempted,
            result.confirmed,
            result.required,
            result.successful,
            result.fully_replicated,
        )

        return result





    async def lookup_value(
        self,
        key: bytes,
        *,
        cache_result: bool = True,
    ) -> NodeRecord | None:

        if not isinstance(key, bytes) or len(key) != 32:
            raise ValueError(
                "DHT key must be exactly 32 bytes"
            )

        best_record = await self.dht_storage.get(key)

        known: dict[bytes, Contact] = {
            contact.node_id: contact
            for contact in self.routing_table.closest(
                key,
                limit=self.config.k_bucket_size,
            )

            if contact.node_id
            != self.identity.node_id
        }
        queried: set[bytes] = set()
        def distance(contact: Contact) -> int:
            return int.from_bytes(
                bytes(
                    a ^ b

                    for a, b in zip(
                        contact.node_id,
                        key,
                    )
                ),
                "big",
            )

        async def query(contact: Contact):
            try:
                return await self.find_value(
                    contact,
                    key,
                    return_contacts=True,
                )
            except asyncio.CancelledError:
                raise

            except (
                OSError,
                RpcError,
                PayloadError,
            ):
                return None, []

        while True:

            candidates = sorted(
                known.values(),
                key=distance,
            )[:self.config.k_bucket_size]

            pending = [
                contact
                for contact in candidates
                if contact.node_id not in queried
            ]

            if not pending:
                break

            batch = pending[:self.config.alpha]

            for contact in batch:

                queried.add(contact.node_id)

            results = await asyncio.gather(
                *(query(contact) for contact in batch)
            )

            for record, contacts in results:
                if record is not None:
                    try:
                        validate_node_record(record)

                        if node_record_key(
                            record.node_id
                        ) != key:

                            continue

                        if cache_result:

                            await self.dht_storage.put(
                                record
                            )

                        else:
                            await self.dht_storage.put(
                                record,
                                cache_result=False,
                            )

                    except (
                        RecordError,
                        RecordRollbackError,
                        RecordConflictError,
                    ):
                        continue
                    if (
                        best_record is None

                        or record.sequence_number
                        > best_record.sequence_number
                    ):

                        best_record = record

                for contact in contacts:

                    validate_contact(contact)

                    if (
                        contact.node_id
                        == self.identity.node_id
                    ):

                        continue

                    known.setdefault(
                        contact.node_id,
                        contact,
                    )

        # Обычный режим остаётся неизменным.

        if cache_result:

            return await self.dht_storage.get(key)

        # Диагностический режим: учитываем запись,
        # которая могла поступить через STORE
        # во время выполнения поиска.

        current_record = (
            await self.dht_storage.get(key)
        )

        if current_record is not None:
            if (
                best_record is None
                or current_record.sequence_number
                > best_record.sequence_number
            ):
                best_record = current_record

        if best_record is None:
            return None

        # Повторно проверяем актуальность результата
        # перед возвратом вызывающему коду.

        try:
            await self.dht_storage.put(
                best_record,
                cache_result=False,
            )

        except (
            RecordError,
            RecordRollbackError,
            RecordConflictError,
        ):

            return None
        return best_record



    async def refresh_routing_table(self) -> None:
        """
        Обновляет таблицу маршрутизации независимо
        от наличия опубликованных DHT-записей.
        """

        async with self._routing_refresh_lock:
            before = self.routing_table.size()

            # Self-lookup обнаруживает доступные узлы
            # через существующие контакты.
            # Проверка найденных контактов выполняется
            # механизмом lookup_node через PING.
            result = await self.lookup_node(
                self.identity.node_id,
                candidate_limit=self.config.k_bucket_size,
            )

            after = self.routing_table.size()

            logger.info(
                "local_node=%s event=routing_refresh "
                "contacts_before=%d contacts_after=%d "
                "rpc_count=%d iterations=%d",
                self.local_node_label,
                before,
                after,
                result.rpc_count,
                result.iterations,
            )

    async def lookup_node(
            self,
            target_node_id: bytes,
            *,
            collect_trace: bool = False,
            candidate_limit: int | None = None,
            before_query: Callable[
                              [Contact, bytes],
                              Awaitable[None],
                          ] | None = None,
    ) -> LookupResult:
        if candidate_limit is None:
            candidate_limit = self.config.k_bucket_size

        if candidate_limit <= 0:
            raise ValueError("candidate_limit must be positive")

        initial_contacts = self.routing_table.closest(
            target_node_id,
            limit=candidate_limit,
        )
        verification_tasks: dict[bytes, asyncio.Task[bool]] = {}

        async def find_node_callback(
                contact: Contact,
                target: bytes,
        ) -> list[Contact]:

            if before_query is not None:
                await before_query(
                    contact,
                    target,
                )

            return await self.find_node(
                contact=contact,
                target_node_id=target,
            )

        async def verify_callback(contact: Contact) -> bool:

            async def check_contact() -> bool:
                try:
                    await self.ping(
                        host=contact.host,
                        port=contact.port,
                        expected_node_id=contact.node_id,
                    )
                    return True

                except (OSError, RpcError):
                    return False

            task = verification_tasks.get(contact.node_id)

            if task is None:
                task = asyncio.create_task(check_contact())
                verification_tasks[contact.node_id] = task

            return await asyncio.shield(task)

        result = await iterative_lookup(
            local_node_id=self.identity.node_id,
            target_node_id=target_node_id,
            initial_contacts=initial_contacts,
            k=candidate_limit,
            alpha=self.config.alpha,
            find_node=find_node_callback,
            verify_contact=verify_callback,
            collect_trace=collect_trace,
        )

        logger.info(
            "local_node=%s event=lookup_completed "
            "target_node_id=%s found=%s "
            "rpc_count=%d iterations=%d "
            "timeouts=%d duration_ms=%.2f",
            self.local_node_label,
            target_node_id.hex(),
            result.found,
            result.rpc_count,
            result.iterations,
            result.timeouts,
            result.duration_ms,
        )

        return result

    async def refresh_published_record(
            self,
            record: NodeRecord,
    ) -> bool:
        if record.node_id != self.identity.node_id:
            raise ValueError("Cannot refresh a foreign record")

        async with self._refresh_lock:
            key = node_record_key(record.node_id)

            current = await self.published_registry.get_stored(
                key
            )

            if current != record:
                return False

            now = int(time.time())
            ttl = record.expires_at - record.issued_at

            pending = await self.published_registry.get_pending(
                key
            )

            if pending is not None:
                if (
                        pending.node_id != self.identity.node_id
                        or pending.identity_public_key
                        != self.identity.public_key
                        or pending.sequence_number
                        <= record.sequence_number
                ):
                    logger.error(
                        "event=invalid_pending_refresh key=%s",
                        key.hex(),
                    )
                    return False

                if pending.expires_at > now:
                    # Пока pending действительна,
                    # повторяем те же подписанные байты.
                    new_record = pending

                else:
                    # Просроченную pending нельзя отправлять.
                    # Её sequence_number уже мог попасть
                    # на одну или несколько реплик.
                    if pending.sequence_number >= UINT64_MAX:
                        return False

                    new_record = create_node_record(
                        identity=self.identity,
                        addresses=list(record.addresses),
                        sequence_number=(
                                pending.sequence_number + 1
                        ),
                        ttl_seconds=min(
                            ttl, MAX_TTL_SECONDS
                        ),
                    )

                    await self.published_registry.save_pending(
                        new_record
                    )

            else:
                if now < record.issued_at + ttl / 2:
                    return False

                if record.sequence_number >= UINT64_MAX:
                    return False

                new_record = create_node_record(
                    identity=self.identity,
                    addresses=list(record.addresses),
                    sequence_number=record.sequence_number + 1,
                    ttl_seconds=min(
                        ttl, MAX_TTL_SECONDS
                    ),
                )

                await self.published_registry.save_pending(
                    new_record
                )

            result = await self.publish_record(new_record)

            if not result.successful:
                logger.warning(
                    "event=refresh_pending "
                    "key=%s sequence=%d confirmed=%d",
                    key.hex(),
                    new_record.sequence_number,
                    result.confirmed,
                )
                return False

            registered = await self.published_registry.get(key)

            if registered != new_record:
                logger.error(
                    "event=refresh_registry_mismatch key=%s",
                    key.hex(),
                )
                return False

            await self.published_registry.clear_pending(key)

            logger.info(
                "event=record_refreshed "
                "key=%s old_sequence=%d new_sequence=%d",
                key.hex(),
                record.sequence_number,
                new_record.sequence_number,
            )

            return True

    async def maintain_published_records(self) -> None:


        async with self._maintenance_lock:
            await self.published_registry.cleanup()

            records = await self.published_registry.list_active()

            stored_records = await self.published_registry.list_stored()

            for stored_record in stored_records:
                if (
                        stored_record.expires_at <= int(time.time())
                        and stored_record not in records
                ):
                    records.append(stored_record)

            for record in records:

                if record.node_id != self.identity.node_id:
                    logger.warning(
                        "local_node=%s event=maintenance_skipped_foreign_record "
                        "record_node_id=%s",
                        self.local_node_label,
                        record.node_id.hex(),
                    )
                    continue

                key = node_record_key(record.node_id)

                try:

                    self.published_registry._validate_saved_record(record)


                    refreshed = await self.refresh_published_record(record)

                    if refreshed:
                        logger.info(
                            "event=maintenance_record_refreshed key=%s",
                            key.hex(),
                        )
                        continue

                    if record.expires_at <= int(time.time()):
                        continue


                    lookup = await self.lookup_node(
                        key,
                        candidate_limit=max(
                            self.config.k_bucket_size,
                            5,
                        ),
                    )


                    result = await self.replica_maintenance.maintain(
                        record,
                        lookup.closest_contacts,
                    )

                    logger.info(
                        "local_node=%s event=replica_maintenance "
                        "key=%s checked=%d existing=%d repaired=%d "
                        "confirmed=%d successful=%s fully_replicated=%s",
                        self.local_node_label,
                        key.hex(),
                        result.checked,
                        result.existing,
                        result.repaired,
                        result.confirmed,
                        result.successful,
                        result.fully_replicated,
                    )

                except asyncio.CancelledError:
                    raise

                except ValueError as exc:
                    logger.warning(
                        "local_node=%s event=maintenance_invalid_record "
                        "key=%s error=%s",
                        self.local_node_label,
                        key.hex(),
                        exc,
                    )

                except Exception:
                    logger.exception(
                        "local_node=%s event=replica_maintenance_error "
                        "key=%s",
                        self.local_node_label,
                        key.hex(),
                    )




    async def maintain_published_aliases(self) -> None:
        """Проверяет и восстанавливает реплики своих псевдонимов."""

        registry = self.published_alias_registry

        async with self._alias_maintenance_lock:
            await registry.cleanup()
            records = await registry.list_active()

            for record in records:
                if record.node_id != self.identity.node_id:
                    logger.warning(
                        "event=alias_maintenance_foreign "
                        "alias=%s",
                        record.alias,
                    )
                    continue

                try:
                    # Сначала пытаемся продлить запись.
                    refreshed = await self.refresh_published_alias(
                        record
                    )

                    if refreshed:
                        continue

                    # Просроченные записи не восстанавливаем.
                    if record.expires_at <= int(time.time()):
                        continue

                    key = alias_record_key(record.alias)

                    lookup = await self.lookup_node(
                        key,
                        candidate_limit=max(
                            self.config.k_bucket_size,
                            5,
                        ),
                    )

                    result = await (
                        self.alias_replica_maintenance.maintain(
                            record,
                            lookup.closest_contacts,
                        )
                    )

                    logger.info(
                        "event=alias_replica_maintenance "
                        "alias=%s checked=%d existing=%d "
                        "repaired=%d confirmed=%d "
                        "successful=%s",
                        record.alias,
                        result.checked,
                        result.existing,
                        result.repaired,
                        result.confirmed,
                        result.successful,
                    )

                except asyncio.CancelledError:
                    raise

                except Exception:
                    logger.exception(
                        "event=alias_maintenance_error alias=%s",
                        record.alias,
                    )



    async def _routing_refresh_loop(self) -> None:
        """
        Периодически обновляет таблицу маршрутизации.

        Не зависит от наличия опубликованных
        DHT-записей или псевдонимов.
        """

        try:
            while True:
                await asyncio.sleep(
                    self._routing_refresh_interval
                )

                try:
                    await self.refresh_routing_table()

                except asyncio.CancelledError:
                    raise

                except Exception:
                    logger.exception(
                        "local_node=%s "
                        "event=routing_refresh_error",
                        self.local_node_label,
                    )

        except asyncio.CancelledError:
            logger.info(
                "local_node=%s "
                "event=routing_refresh_stopped",
                self.local_node_label,
            )
            raise


    async def _maintenance_loop(self) -> None:


        try:
            while True:

                await asyncio.sleep(
                    self._maintenance_interval
                )

                try:
                    await self.maintain_published_records()
                    await self.maintain_published_aliases()

                except asyncio.CancelledError:
                    raise

                except Exception:
                    logger.exception(
                        "local_node=%s event=maintenance_cycle_error",
                        self.local_node_label,
                    )

        except asyncio.CancelledError:
            logger.info(
                "local_node=%s event=maintenance_stopped",
                self.local_node_label,
            )
            raise




    async def _bootstrap(self) -> None:

        if not self.config.bootstrap_peers:
            logger.info("No bootstrap peers configured")
            return

        successful_peers = 0

        for peer in self.config.bootstrap_peers:
            host = peer["host"]
            port = peer["port"]

            expected_node_id = None

            if self.secure_transport:
                node_id_hex = peer.get("node_id")

                if node_id_hex is None:
                    raise ValueError(
                        "Secure bootstrap requires a trusted NodeID "
                        f"for {host}:{port}"
                    )

                try:
                    expected_node_id = bytes.fromhex(node_id_hex)

                except (ValueError, TypeError) as exc:
                    raise ValueError(
                        f"Invalid bootstrap NodeID for {host}:{port}"
                    ) from exc

                if len(expected_node_id) != 32:
                    raise ValueError(
                        "Bootstrap NodeID must be 32 bytes"
                    )

                if (
                    self.allowed_node_ids is not None
                    and expected_node_id not in self.allowed_node_ids
                ):
                    raise ValueError(
                        "Bootstrap NodeID is not authorized: "
                        f"{expected_node_id.hex()}"
                    )

            logger.info(
                "Bootstrap peer %s:%d",
                host,
                port,
            )

            try:
                await self.ping(
                    host=host,
                    port=port,
                    expected_node_id=expected_node_id,
                )

                successful_peers += 1

            except (OSError, RpcError) as exc:
                logger.warning(
                    "Bootstrap peer %s:%d unavailable: %s",
                    host,
                    port,
                    exc,
                )

        if successful_peers == 0:
            logger.warning(
                "local_node=%s event=bootstrap_failed "
                "reason=no_available_peers",
                self.local_node_label,
            )

            return

        logger.info(
            "local_node=%s event=bootstrap_lookup_started "
            "successful_peers=%d",
            self.local_node_label,
            successful_peers,
        )

        result = await self.lookup_node(
            self.identity.node_id
        )

        logger.info(
            "local_node=%s event=bootstrap_lookup_completed "
            "contacts_count=%d rpc_count=%d "
            "iterations=%d duration_ms=%.2f",
            self.local_node_label,
            len(result.closest_contacts),
            result.rpc_count,
            result.iterations,
            result.duration_ms,
        )



    async def store_alias(
        self,
        contact: Contact,
        record: AliasRecord,
    ) -> bool:
        """Отправляет подписанный псевдоним другому узлу."""
        validate_contact(contact)
        validate_alias_record(record)

        key = alias_record_key(record.alias)
        request_id = secrets.token_bytes(16)

        request = Frame(
            version=self.config.protocol_version,
            message_type=MessageType.STORE_ALIAS_REQUEST,
            flags=0,
            request_id=request_id,
            payload=encode_store_alias_request(record),
        )

        response = await self._send_rpc(
            contact=contact,
            frame=request,
        )

        if response.request_id != request_id:
            raise RpcError("STORE_ALIAS request_id mismatch")

        if response.message_type != MessageType.STORE_ALIAS_RESPONSE:
            raise RpcError(
                "Expected STORE_ALIAS_RESPONSE, "
                f"received {response.message_type.name}"
            )

        try:
            result = decode_store_alias_response(response.payload)
        except PayloadError as exc:
            raise RpcError(
                f"Invalid STORE_ALIAS response: {exc}"
            ) from exc

        if result["key"] != key:
            raise RpcError("STORE_ALIAS key mismatch")

        if not result["stored"]:
            raise RpcError("Remote node rejected alias")

        logger.info(
            "event=alias_store_success peer=%s key=%s",
            contact.node_id.hex(),
            key.hex(),
        )
        return True


    async def publish_alias(
        self,
        record: AliasRecord,
    ) -> AliasReplicationResult:
        """Публикует собственный псевдоним на узлах DHT."""
        validate_alias_record(record)

        if record.node_id != self.identity.node_id:
            raise ValueError("Cannot publish a foreign alias")

        if record.identity_public_key != self.identity.public_key:
            raise ValueError("Alias public key mismatch")

        key = alias_record_key(record.alias)

        replication_factor = 3
        required_confirmations = 2

        lookup = await self.lookup_node(
            key,
            candidate_limit=max(
                self.config.k_bucket_size,
                replication_factor + 2,
            ),
        )

        result = await replicate_alias(
            record=record,
            contacts=lookup.closest_contacts,
            store=self.store_alias,
            replication_factor=replication_factor,
            required_confirmations=required_confirmations,
        )

        if result.successful:
            registered = await self.published_alias_registry.add(
                record
            )

            if not registered:
                logger.warning(
                    "event=alias_registry_rejected "
                    "alias=%s sequence=%d",
                    record.alias,
                    record.sequence_number,
                )

        logger.info(
            "event=alias_published "
            "alias=%s attempted=%d confirmed=%d "
            "required=%d successful=%s",
            record.alias,
            result.attempted,
            result.confirmed,
            result.required,
            result.successful,
        )

        return result





    async def refresh_published_alias(
        self,
        record: AliasRecord,
    ) -> bool:
        """Продлевает срок действия собственного псевдонима."""
        if record.node_id != self.identity.node_id:
            raise ValueError("Cannot refresh a foreign alias")

        if record.identity_public_key != self.identity.public_key:
            raise ValueError("Alias public key mismatch")

        async with self._alias_refresh_lock:
            key = alias_record_key(record.alias)

            current = await self.published_alias_registry.get_stored(
                key
            )

            # Запись могла обновиться в другом вызове.
            if current != record:
                return False

            now = int(time.time())
            ttl = record.expires_at - record.issued_at

            pending = await self.published_alias_registry.get_pending(
                key
            )

            if pending is not None:
                if (
                    pending.node_id != self.identity.node_id
                    or pending.identity_public_key
                    != self.identity.public_key
                    or pending.sequence_number
                    <= record.sequence_number
                ):
                    logger.error(
                        "event=invalid_pending_alias alias=%s",
                        record.alias,
                    )
                    return False

                if pending.expires_at > now:
                    # Повторно отправляем ту же запись.
                    new_record = pending
                else:
                    # Версия pending уже могла попасть на реплики.
                    # Поэтому используем следующий номер.
                    if pending.sequence_number >= 2**64 - 1:
                        return False

                    new_record = create_alias_record(
                        identity=self.identity,
                        alias=record.alias,
                        sequence_number=pending.sequence_number + 1,
                        ttl_seconds=min(ttl, ALIAS_MAX_TTL_SECONDS),
                    )

                    await self.published_alias_registry.save_pending(
                        new_record
                    )
            else:
                # Продлеваем после прохождения половины TTL.
                if now < record.issued_at + ttl / 2:
                    return False

                if record.sequence_number >= 2**64 - 1:
                    return False

                new_record = create_alias_record(
                    identity=self.identity,
                    alias=record.alias,
                    sequence_number=record.sequence_number + 1,
                    ttl_seconds=ttl,
                )

                # Сначала сохраняем pending на диск.
                await self.published_alias_registry.save_pending(
                    new_record
                )

            result = await self.publish_alias(new_record)

            if not result.successful:
                logger.warning(
                    "event=alias_refresh_pending "
                    "alias=%s sequence=%d confirmed=%d",
                    record.alias,
                    new_record.sequence_number,
                    result.confirmed,
                )
                return False

            registered = await self.published_alias_registry.get_stored(
                key
            )

            if registered != new_record:
                logger.error(
                    "event=alias_refresh_registry_mismatch "
                    "alias=%s",
                    record.alias,
                )
                return False

            await self.published_alias_registry.clear_pending(key)

            logger.info(
                "event=alias_refreshed "
                "alias=%s old_sequence=%d new_sequence=%d",
                record.alias,
                record.sequence_number,
                new_record.sequence_number,
            )

            return True



    async def find_alias(
        self,
        contact: Contact,
        alias: str,
    ) -> list[AliasRecord]:
        """Получает подписанные записи псевдонима от узла."""
        validate_contact(contact)

        key = alias_record_key(alias)
        request_id = secrets.token_bytes(16)

        request = Frame(
            version=self.config.protocol_version,
            message_type=MessageType.FIND_ALIAS_REQUEST,
            flags=0,
            request_id=request_id,
            payload=encode_find_alias_request(alias),
        )

        response = await self._send_rpc(
            contact=contact,
            frame=request,
        )

        if response.request_id != request_id:
            raise RpcError("FIND_ALIAS request_id mismatch")

        if response.message_type != MessageType.FIND_ALIAS_RESPONSE:
            raise RpcError(
                "Expected FIND_ALIAS_RESPONSE, "
                f"received {response.message_type.name}"
            )

        try:
            result = decode_find_alias_response(response.payload)
        except PayloadError as exc:
            raise RpcError(
                f"Invalid FIND_ALIAS response: {exc}"
            ) from exc

        if result["key"] != key or result["alias"] != alias:
            raise RpcError("FIND_ALIAS returned unexpected alias")

        logger.info(
            "event=alias_find_success peer=%s alias=%s count=%d",
            contact.node_id.hex(),
            alias,
            len(result["records"]),
        )

        return result["records"]


    async def lookup_alias(
        self,
        alias: str,
    ) -> list[AliasRecord]:
        """Ищет псевдоним среди ближайших узлов DHT."""
        key = alias_record_key(alias)

        lookup = await self.lookup_node(
            key,
            candidate_limit=max(
                self.config.k_bucket_size,
                5,
            ),
        )

        # Сначала проверяем локальное хранилище.
        local_records = await self.alias_storage.get_all(alias)

        records_by_owner = {
            record.node_id: record
            for record in local_records
        }

        # Опрашиваем найденных кандидатов.
        for contact in lookup.closest_contacts:
            try:
                remote_records = await self.find_alias(
                    contact, alias
                )
            except asyncio.CancelledError:
                raise
            except (OSError, RpcError, PayloadError, ValueError):
                continue

            for record in remote_records:
                validate_alias_record(record)

                previous = records_by_owner.get(record.node_id)

                if (
                    previous is None
                    or record.sequence_number > previous.sequence_number
                ):
                    records_by_owner[record.node_id] = record

        records = list(records_by_owner.values())

        # Согласованный порядок между узлами,
        # если они получили одинаковый набор записей.
        records.sort(
            key=lambda record: (
                record.node_id,
                -record.sequence_number,
            )
        )

        logger.info(
            "event=alias_lookup alias=%s owners=%d",
            alias,
            len(records),
        )

        return records

        # async def _lookup_tunnel_candidates(
        #         self,
        #         target_node_id: bytes,
        # ) -> LookupResult:
        #     """Поиск кандидатов для туннеля через DHT."""
        #
        #     return await self.lookup_node(
        #         target_node_id,
        #         candidate_limit=max(
        #             self.config.k_bucket_size,
        #             self.config.tunnel_relay_count * 2 + 2,
        #         ),
        #     )
        #
        # async def _verify_tunnel_candidate(
        #         self,
        #         contact: Contact,
        # ) -> bool:
        #     """Проверка доступности участника туннеля."""
        #
        #     if not self.ake_enabled:
        #         return False
        #
        #     try:
        #         await self.ping(
        #             host=contact.host,
        #             port=contact.port,
        #             expected_node_id=contact.node_id,
        #             update_routing=False,
        #         )
        #
        #         return True
        #
        #     except asyncio.CancelledError:
        #         raise
        #
        #     except (
        #             OSError,
        #             RpcError,
        #             PayloadError,
        #             TimeoutError,
        #     ):
        #         return False
        #
        # async def select_tunnel_route(
        #         self,
        #         destination_node_id: bytes,
        #         *,
        #         excluded_node_ids: set[bytes] | None = None,
        # ) -> SelectedRoute:
        #     """Выбирает маршрут защищённого туннеля."""
        #
        #     if not self.ake_enabled:
        #         raise RouteSelectionError(
        #             "Advanced tunnels require AKE transport"
        #         )
        #
        #     return await self.route_selector.select_route(
        #         destination_node_id,
        #         excluded_node_ids=excluded_node_ids,
        #     )
        #
        # return records

    async def _lookup_tunnel_candidates(
        self,
        target_node_id: bytes,
    ) -> LookupResult:
        """Поиск кандидатов для туннеля через DHT."""

        return await self.lookup_node(
            target_node_id,
            candidate_limit=max(
                self.config.k_bucket_size,
                self.config.tunnel_relay_count * 2 + 2,
            ),
        )

    async def _verify_tunnel_candidate(
            self,
            contact: Contact,
    ) -> bool:
        """Verify a tunnel candidate and update its profile."""

        if not self.ake_enabled:
            return False

        try:
            latency_ms = await self.ping(
                host=contact.host,
                port=contact.port,
                expected_node_id=contact.node_id,
                update_routing=False,
            )

        except asyncio.CancelledError:
            raise

        except (
                OSError,
                RpcError,
                PayloadError,
                TimeoutError,
        ):

            profile = self.relay_profiles.observe(
                contact,
                successful=False,
            )

            logger.debug(
                "local_node=%s "
                "event=relay_probe_failed "
                "peer=%s "
                "success_ema=%.6f "
                "consecutive_failures=%d",
                self.local_node_label,
                contact.node_id.hex(),
                profile.success_ema,
                profile.consecutive_failures,
            )

            return False

        profile = self.relay_profiles.observe(
            contact,
            successful=True,
            latency_ms=latency_ms,
        )

        logger.debug(
            "local_node=%s "
            "event=relay_probe_success "
            "peer=%s "
            "latency_ms=%.3f "
            "latency_ema_ms=%.3f "
            "success_ema=%.6f",
            self.local_node_label,
            contact.node_id.hex(),
            latency_ms,
            profile.latency_ema_ms,
            profile.success_ema,
        )

        return True

    def get_relay_profiles(self) -> list[dict]:
        """Return local relay profiles with calculated ratings."""

        result = []

        for item in self.relay_profiles.snapshot():

            node_id = bytes.fromhex(
                item["node_id"]
            )

            profile = self.relay_profiles.get(
                node_id
            )

            if profile is None:
                continue

            result.append({
                **item,

                "rating": calculate_relay_rating(
                    profile
                ),
            })

        result.sort(
            key=lambda item: (
                -item["rating"],
                item["node_id"],
            )
        )

        return result

    async def select_tunnel_route(
        self,
        destination_node_id: bytes,
        *,
        excluded_node_ids: set[bytes] | None = None,
    ) -> SelectedRoute:
        """Выбирает маршрут защищённого туннеля."""

        if not self.ake_enabled:
            raise RouteSelectionError(
                "Advanced tunnels require AKE transport"
            )

        return await self.route_selector.select_route(
            destination_node_id,
            excluded_node_ids=excluded_node_ids,
        )

    async def build_tunnel(
        self,
        destination_node_id: bytes,
        *,
        excluded_node_ids: set[bytes] | None = None,
    ) -> Tunnel:
        """Строит защищённый многопереходный туннель."""

        if (
            not self.ake_enabled
            or self.tunnel_manager is None
        ):
            raise TunnelManagerError(
                "Advanced tunnels require AKE transport"
            )

        return await self.tunnel_manager.build_tunnel(
            destination_node_id,
            excluded_node_ids=excluded_node_ids,
        )

    def _get_tunnel_data_route(
            self,
            tunnel_id: bytes,
    ) -> SelectedRoute | None:
        """Возвращает подтверждённый маршрут туннеля."""

        entry = self.tunnel_storage.get(
            tunnel_id
        )

        if entry is None or not entry.is_active:
            return None

        if entry.role == TunnelRole.SOURCE:
            if self.tunnel_manager is None:
                return None

            return self.tunnel_manager.get_selected_route(
                tunnel_id
            )

        if self.tunnel_relay is None:
            return None

        request = self.tunnel_relay.get_ready_request(
            tunnel_id
        )

        if request is None:
            return None

        return request.selected

    def set_tunnel_delivery_handler(
            self,
            handler,
    ) -> None:
        """Регистрирует асинхронный обработчик доставки."""

        if handler is not None and not callable(handler):
            raise TunnelDataError(
                "Invalid tunnel delivery handler"
            )

        self._tunnel_delivery_handler = handler

    async def _deliver_tunnel_data(
            self,
            entry: LocalTunnelEntry,
            payload: dict,
    ) -> bool:
        """Обрабатывает данные на конечном узле."""

        if entry.role == TunnelRole.RELAY:
            return False

        if not entry.is_active:
            return False

        # Низкоуровневый обработчик для тестирования
        # транспортного уровня.
        if self._tunnel_delivery_handler is not None:

            accepted = await self._tunnel_delivery_handler(
                entry,
                payload,
            )

            if type(accepted) is not bool:
                raise TunnelDataError(
                    "Invalid delivery handler result"
                )

            return accepted

        # Основной режим: сквозное шифрование.
        if self.e2e_transport is None:
            return False

        return await self.e2e_transport.handle_data(
            entry,
            payload,
        )

    async def send_tunnel_data(
            self,
            tunnel_id: bytes,
            ciphertext: bytes,
            *,
            direction: str = FORWARD,
    ) -> bytes:
        """Передаёт данные через активный туннель."""

        if (
                not self.ake_enabled
                or self.tunnel_data_plane is None
        ):
            raise TunnelDataError(
                "Tunnel DATA requires AKE transport"
            )

        return await self.tunnel_data_plane.send_data(
            tunnel_id,
            ciphertext,
            direction=direction,
        )

    def set_e2e_delivery_handler(
        self,
        handler,
    ) -> None:
        """Регистрирует обработчик расшифрованных данных."""

        if handler is not None and not callable(handler):
            raise E2EError(
                "Invalid E2E delivery handler"
            )

        self._e2e_delivery_handler = handler

    async def _deliver_e2e_data(
            self,
            entry,
            plaintext: bytes,
    ) -> bool:
        """Обрабатывает расшифрованные E2E-данные."""

        if entry.role == TunnelRole.RELAY:
            return False

        if not entry.is_active:
            return False

        # Сохраняем существующий низкоуровневый
        # обработчик для совместимости с E2E-тестами.

        if self._e2e_delivery_handler is not None:
            accepted = await self._e2e_delivery_handler(
                entry,
                plaintext,
            )

            return accepted is True

        # Sprint 7: файловый протокол.

        if is_file_message(plaintext):

            if self.file_manager is None:
                logger.warning(
                    "local_node=%s "
                    "event=file_service_disabled",
                    self.local_node_label,
                )

                return False

            route = entry.tunnel.route

            if entry.role == TunnelRole.SOURCE:

                peer_node_id = (
                    route.destination_node_id
                )

            elif entry.role == TunnelRole.DESTINATION:

                peer_node_id = (
                    route.source_node_id
                )

            else:

                return False

            try:

                await self.file_manager.handle_message(
                    peer_node_id,
                    plaintext,
                )

                # Неожиданный, но корректно сформированный
                # ACK не должен разрушать E2E-сессию.
                return True

            except asyncio.CancelledError:

                raise

            except (
                    FileProtocolError,
                    FileTransferError,
                    OSError,
            ) as exc:

                logger.warning(
                    "local_node=%s "
                    "event=file_message_rejected "
                    "peer=%s "
                    "error_type=%s",
                    self.local_node_label,
                    peer_node_id.hex(),
                    type(exc).__name__,
                )

                return False


        if self.app_manager is None:
            return False

        return await self.app_manager.handle_data(
            entry,
            plaintext,
        )

    async def establish_tunnel_e2e(
        self,
        tunnel_id: bytes,
    ) -> E2ESession:
        """Устанавливает сквозную сессию через туннель."""

        if (
            not self.ake_enabled
            or self.e2e_transport is None
        ):
            raise E2EError(
                "E2E requires AKE transport"
            )

        return await self.e2e_transport.establish(
            tunnel_id
        )

    def is_tunnel_e2e_established(
        self,
        tunnel_id: bytes,
    ) -> bool:
        """Проверяет наличие активной E2E-сессии."""

        if self.e2e_sessions is None:
            return False

        return self.e2e_sessions.is_established(
            tunnel_id
        )

    async def send_e2e_data(
        self,
        tunnel_id: bytes,
        plaintext: bytes,
    ) -> bytes:
        """Шифрует и отправляет данные через туннель."""

        if (
            not self.ake_enabled
            or self.e2e_transport is None
        ):
            raise E2EError(
                "E2E requires AKE transport"
            )

        return await self.e2e_transport.send_data(
            tunnel_id,
            plaintext,
        )

    def _get_file_peer(
        self,
        entry,
    ) -> bytes:

        route = entry.tunnel.route

        if entry.role == TunnelRole.SOURCE:

            return route.destination_node_id

        if entry.role == TunnelRole.DESTINATION:

            return route.source_node_id

        raise FileTransferError(
            "File transfer requires tunnel endpoint"
        )

    def _select_file_tunnel(
        self,
        peer_node_id: bytes,
    ) -> bytes:
        """Select an established E2E tunnel to the peer."""

        if (
            type(peer_node_id) is not bytes

            or len(peer_node_id) != 32
        ):

            raise FileTransferError(
                "Invalid file transfer peer NodeID"
            )

        if peer_node_id == self.identity.node_id:

            raise FileTransferError(
                "Cannot transfer a file to local node"
            )

        candidates = []

        for entry in self.tunnel_storage.active_entries():

            if entry.role not in {
                TunnelRole.SOURCE,
                TunnelRole.DESTINATION,
            }:

                continue

            if self._get_file_peer(entry) != peer_node_id:

                continue

            if entry.is_expired():

                continue

            if not self.is_tunnel_e2e_established(
                entry.tunnel_id
            ):

                continue

            candidates.append(entry)

        if not candidates:

            raise FileTransferError(
                "No established E2E tunnel to file peer"
            )

        selected = max(
            candidates,

            key=lambda entry: (
                entry.remaining_ttl()
            ),
        )

        return selected.tunnel_id

    async def _send_file_e2e(
            self,
            peer_node_id: bytes,
            plaintext: bytes,
    ) -> None:
        """Send file data using an established secure tunnel."""

        if not self.ake_enabled or self.file_manager is None:
            raise FileTransferError(
                "File transfer service is disabled"
            )

        try:
            tunnel_id = self._select_file_tunnel(
                peer_node_id
            )

        except FileTransferError as exc:
            raise ConnectionError(
                "No available secure file transfer tunnel"
            ) from exc

        try:
            await self.send_e2e_data(
                tunnel_id,
                plaintext,
            )

        except asyncio.CancelledError:
            raise

        except (
                TunnelDataError,
                E2EError,
                RpcError,
                OSError,
                TimeoutError,
        ) as exc:

            entry = self.tunnel_storage.get(
                tunnel_id
            )

            if (
                    entry is not None
                    and entry.is_active
                    and not entry.is_expired()
            ):
                entry.state_machine.mark_degraded(
                    "file_delivery_failed"
                )

            if self.e2e_sessions is not None:
                self.e2e_sessions.fail(
                    tunnel_id
                )

            self.cleanup_tunnel_resources()

            logger.warning(
                "local_node=%s "
                "event=file_tunnel_failed "
                "tunnel_id=%s peer=%s error_type=%s",
                self.local_node_label,
                tunnel_id.hex(),
                peer_node_id.hex(),
                type(exc).__name__,
            )

            raise ConnectionError(
                "Secure file transfer tunnel failed"
            ) from exc

    async def send_file(
        self,
        tunnel_id: bytes,
        path,
    ) -> FileTransferResult:
        """Send a file to the endpoint of a secure tunnel."""

        if self.file_manager is None:

            raise FileTransferError(
                "File transfer service is disabled"
            )

        resolved_id = self._resolve_app_tunnel_id(
            tunnel_id
        )

        entry = self.tunnel_storage.get(
            resolved_id
        )

        if entry is None:

            raise FileTransferError(
                "File transfer tunnel not found"
            )

        peer_node_id = self._get_file_peer(
            entry
        )

        return await self.file_manager.send_file(
            peer_node_id,
            path,
        )

    async def send_file_to(
        self,
        peer_node_id: bytes,
        path,
    ) -> FileTransferResult:
        """Send a file through an available E2E tunnel."""

        if self.file_manager is None:

            raise FileTransferError(
                "File transfer service is disabled"
            )

        self._select_file_tunnel(
            peer_node_id
        )

        return await self.file_manager.send_file(
            peer_node_id,
            path,
        )

    def get_file_transfers(
        self,
    ) -> list[dict]:

        if self.file_manager is None:

            return []

        return self.file_manager.list_transfers()

    def get_received_files(
        self,
    ) -> list[dict]:

        if self.file_manager is None:

            return []

        return self.file_manager.list_received_files()

    async def _file_maintenance_loop(
        self,
    ) -> None:
        """Periodically clean incomplete file transfers."""

        interval = max(
            1.0,

            min(
                30.0,

                self.config.file_timeout_seconds / 4,
            ),
        )

        try:

            while True:

                await asyncio.sleep(interval)

                if self.file_manager is None:

                    return

                try:

                    expired = await (
                        self.file_manager.cleanup_expired()
                    )

                    if expired:

                        logger.info(
                            "local_node=%s "
                            "event=file_transfers_expired "
                            "count=%d",
                            self.local_node_label,
                            expired,
                        )

                except asyncio.CancelledError:

                    raise

                except Exception:

                    logger.exception(
                        "local_node=%s "
                        "event=file_maintenance_error",
                        self.local_node_label,
                    )

        except asyncio.CancelledError:

            raise

    def cleanup_e2e_sessions(self) -> None:
        """Очищает недействительные E2E-сессии."""

        if self.e2e_transport is not None:
            self.e2e_transport.cleanup()


    def set_app_delivery_handler(
        self,
        handler,
    ) -> None:
        """Устанавливает обработчик прикладных сообщений."""

        if handler is not None and not callable(handler):
            raise TypeError(
                "Application delivery handler must be callable"
            )

        self._app_delivery_handler = handler

    async def _deliver_app_message(
        self,
        entry,
        message: dict,
    ) -> bool:
        """Передаёт прикладное сообщение получателю."""

        if entry.role == TunnelRole.RELAY:
            return False

        if not entry.is_active:
            return False

        if self._app_delivery_handler is None:
            return False

        accepted = await self._app_delivery_handler(
            entry,
            message,
        )

        return accepted is True

    async def send_app_message(
            self,
            tunnel_id: bytes,
            content: bytes,
            *,
            message_id: bytes | None = None,
    ) -> dict:
        """Отправляет сообщение через актуальный защищённый туннель."""

        if (
                not self.ake_enabled
                or self.app_manager is None
        ):
            raise ApplicationMessageError(
                "Application messages require AKE transport"
            )

        resolved_id = self._resolve_app_tunnel_id(
            tunnel_id
        )

        return await self.app_manager.send_message(
            resolved_id,
            content,
            message_id=message_id,
        )

    def cleanup_app_messages(self) -> None:
        """Очищает ожидания ACK неактивных туннелей."""

        if self.app_manager is not None:
            self.app_manager.cleanup()

    def get_message_history(
        self,
        *,
        peer_node_id: bytes | None = None,
        direction: MessageDirection | None = None,
        limit: int = 100,
    ) -> tuple[StoredMessage, ...]:
        """Возвращает локальную историю переписки."""

        if self.app_manager is None:
            raise ApplicationMessageError(
                "Application history is unavailable"
            )

        return self.app_manager.history(
            peer_node_id=peer_node_id,
            direction=direction,
            limit=limit,
        )

    def _get_tunnel_close_route(
            self,
            tunnel_id: bytes,
    ) -> SelectedRoute | None:
        """Возвращает маршрут для закрытия туннеля."""

        entry = self.tunnel_storage.get(
            tunnel_id
        )

        if (
                entry is None
                or entry.state == TunnelState.DEAD
                or entry.is_expired()
        ):
            return None

        if entry.role == TunnelRole.SOURCE:

            if self.tunnel_manager is None:
                return None

            return self.tunnel_manager.get_selected_route(
                tunnel_id
            )

        if self.tunnel_relay is None:
            return None

        return self.tunnel_relay.get_close_route(
            tunnel_id
        )

    async def check_tunnel_health(
            self,
            tunnel_id: bytes,
    ) -> bool:
        """Проверяет доступность всей цепочки туннеля."""

        if (
                not self.ake_enabled
                or self.tunnel_health_checker is None
        ):
            raise TunnelHealthError(
                "Tunnel health check requires AKE transport"
            )

        return await self.tunnel_health_checker.check(
            tunnel_id
        )

    def get_tunnel_health_status(
            self,
            tunnel_id: bytes,
    ) -> TunnelHealthStatus | None:
        """Возвращает статистику проверок туннеля."""

        if self.tunnel_maintenance is None:
            return None

        return self.tunnel_maintenance.get_status(
            tunnel_id
        )

    def cleanup_tunnel_resources(self) -> None:
        """Освобождает ресурсы завершённых туннелей."""

        if self.tunnel_closer is not None:
            self.tunnel_closer.cleanup_expired()

        if self.tunnel_manager is not None:
            self.tunnel_manager.cleanup_routes()

        if self.tunnel_relay is not None:
            self.tunnel_relay.cleanup_ready()

        if self.tunnel_maintenance is not None:
            self.tunnel_maintenance.cleanup_statuses()

        self.cleanup_e2e_sessions()

        self.cleanup_app_messages()

        if self.tunnel_pool is not None:
            self.tunnel_pool.cleanup()

        if self.tunnel_pool_controller is not None:
            self.tunnel_pool_controller.cleanup()

    async def close_tunnel(
            self,
            tunnel_id: bytes,
            *,
            reason: str = "close_requested",
    ) -> bool:
        """Закрывает туннель со стороны источника."""

        if (
                not self.ake_enabled
                or self.tunnel_closer is None
        ):
            raise TunnelCloseError(
                "Tunnel close requires AKE transport"
            )

        try:
            return await self.tunnel_closer.close_tunnel(
                tunnel_id,
                reason=reason,
            )

        finally:
            self.cleanup_tunnel_resources()

    async def maintain_tunnels(self) -> None:

        if self.tunnel_maintenance is None:
            return

        self.cleanup_tunnel_resources()

        try:
            await self.tunnel_maintenance.run_once()
            self._cleanup_app_retry_statuses()
            self._schedule_tunnel_recoveries()
            self._schedule_app_retries()
            self._schedule_tunnel_pool_refills()

        finally:
            self.cleanup_tunnel_resources()

    async def _tunnel_maintenance_loop(self) -> None:
        """Независимый цикл обслуживания туннелей."""

        logger.info(
            "local_node=%s "
            "event=tunnel_maintenance_started",
            self.local_node_label,
        )

        try:
            while True:

                await asyncio.sleep(
                    self.config.tunnel_health_check_interval
                )

                try:
                    await self.maintain_tunnels()

                except asyncio.CancelledError:
                    raise

                except Exception:
                    logger.exception(
                        "local_node=%s "
                        "event=tunnel_maintenance_error",
                        self.local_node_label,
                    )

        except asyncio.CancelledError:

            logger.info(
                "local_node=%s "
                "event=tunnel_maintenance_stopped",
                self.local_node_label,
            )

            raise

    def get_tunnel_recovery_status(
            self,
            tunnel_id: bytes,
    ) -> RecoveryAttemptStatus | None:
        """Возвращает состояние восстановления туннеля."""

        if self.tunnel_recovery_controller is None:
            return None

        return self.tunnel_recovery_controller.get_status(
            tunnel_id
        )

    def is_tunnel_recovering(
            self,
            tunnel_id: bytes,
    ) -> bool:
        """Проверяет, выполняется ли восстановление."""

        task = self._tunnel_recovery_tasks.get(
            tunnel_id
        )

        if task is not None and not task.done():
            return True

        if self.tunnel_recovery is None:
            return False

        return self.tunnel_recovery.is_recovering(
            tunnel_id
        )

    def resolve_tunnel_id(
            self,
            tunnel_id: bytes,
    ) -> bytes:
        """Возвращает актуальный TunnelID с учётом замен."""

        if self.tunnel_switcher is None:
            return tunnel_id

        return self.tunnel_switcher.resolve_tunnel_id(
            tunnel_id
        )

    def get_active_replacement(
            self,
            tunnel_id: bytes,
    ) -> bytes | None:
        """Возвращает активную защищённую замену."""

        if self.tunnel_switcher is None:
            return None

        return self.tunnel_switcher.get_active_replacement(
            tunnel_id
        )

    async def _find_pool_replacement(
            self,
            tunnel_id: bytes,
    ) -> TunnelRecoveryResult | None:
        """Ищет готовый защищённый резервный туннель."""

        if (
                self.tunnel_pool is None
                or self.tunnel_manager is None
                or self.tunnel_failure_detector is None
                or self.tunnel_switcher is None
        ):
            return None

        old_entry = self.tunnel_storage.get(tunnel_id)

        if (
                old_entry is None
                or old_entry.role != TunnelRole.SOURCE
                or old_entry.state != TunnelState.DEGRADED
                or old_entry.is_expired()
        ):
            return None

        destination = (
            old_entry.tunnel.route.destination_node_id
        )

        if not self.tunnel_pool.is_registered(destination):
            return None

        candidates = self.tunnel_pool.get_active_entries(
            destination
        )

        if not candidates:
            return None

        old_route = self.tunnel_manager.get_selected_route(
            tunnel_id
        )

        if old_route is None:
            return None

        diagnosis = await self.tunnel_failure_detector.diagnose(
            old_route
        )

        if not diagnosis.destination_available:
            return None

        if (
                self.tunnel_storage.get(tunnel_id)
                is not old_entry
                or old_entry.state != TunnelState.DEGRADED
                or old_entry.is_expired()
        ):
            return None

        for candidate in self.tunnel_pool.get_active_entries(
                destination
        ):
            candidate_id = candidate.tunnel_id

            if candidate_id == tunnel_id:
                continue

            if (
                    set(candidate.tunnel.route.relay_node_ids)
                    & diagnosis.excluded_node_ids
            ):
                continue

            if not self.is_tunnel_e2e_established(candidate_id):
                continue

            if (
                    self.tunnel_switcher.resolve_tunnel_id(
                        candidate_id
                    ) != candidate_id
            ):
                continue

            # Проверяем реальную доступность маршрута,
            # а не только сохранённое состояние ACTIVE.
            if not await self.check_tunnel_health(candidate_id):
                continue

            if (
                    self.tunnel_storage.get(candidate_id)
                    is not candidate
                    or not candidate.is_active
                    or not self.is_tunnel_e2e_established(
                        candidate_id
                    )
            ):
                continue

            if (
                    self.tunnel_storage.get(tunnel_id)
                    is not old_entry
                    or old_entry.state != TunnelState.DEGRADED
                    or old_entry.is_expired()
            ):
                return None

            logger.info(
                "event=tunnel_pool_reserve_selected "
                "old_tunnel_id=%s new_tunnel_id=%s "
                "destination=%s",
                tunnel_id.hex(),
                candidate_id.hex(),
                destination.hex(),
            )

            return TunnelRecoveryResult(
                old_tunnel_id=tunnel_id,
                new_tunnel=candidate.tunnel,
                diagnosis=diagnosis,
            )

        return None

    async def _recover_degraded_tunnel(
            self,
            tunnel_id: bytes,
    ) -> None:
        if (
                self.tunnel_recovery_controller is None
                or self.tunnel_switcher is None
        ):
            return
        result = None
        reused_reserve = False

        try:

            logger.info(
                "local_node=%s "
                "event=tunnel_recovery_task_started "
                "tunnel_id=%s",
                self.local_node_label,
                tunnel_id.hex(),
            )
            result = await self._find_pool_replacement(
                tunnel_id
            )

            if result is not None:
                reused_reserve = True

                logger.info(
                    "event=tunnel_recovery_using_reserve "
                    "old_tunnel_id=%s new_tunnel_id=%s",
                    result.old_tunnel_id.hex(),
                    result.new_tunnel_id.hex(),
                )

            else:
                result = (
                    await self.tunnel_recovery_controller.attempt(
                        tunnel_id
                    )
                )

            if result is None:
                return

            switch_result = await self.tunnel_switcher.switch(
                result
            )

            logger.info(
                "local_node=%s "
                "event=tunnel_recovery_task_completed "
                "old_tunnel_id=%s new_tunnel_id=%s "
                "remote_close_confirmed=%s "
                "retry_error=%s",
                self.local_node_label,
                switch_result.old_tunnel_id.hex(),
                switch_result.new_tunnel_id.hex(),
                switch_result.remote_close_confirmed,
                switch_result.retry_error,
            )
            if switch_result.retry_result is not None:
                retry = switch_result.retry_result

                logger.info(
                    "event=tunnel_recovery_message_retry_result "
                    "tunnel_id=%s "
                    "delivered=%d failed=%d skipped=%d",
                    switch_result.new_tunnel_id.hex(),
                    retry.delivered_count,
                    retry.failed_count,
                    retry.skipped_count,
                )
        except asyncio.CancelledError:
            logger.info(
                "event=tunnel_recovery_task_cancelled "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )

            raise
        except (TunnelRecoveryError, TunnelSwitchError) as exc:
            logger.warning(
                "local_node=%s "
                "event=tunnel_recovery_task_failed "
                "tunnel_id=%s error=%s",
                self.local_node_label,
                tunnel_id.hex(),
                exc,
            )
        except Exception:
            logger.exception(
                "local_node=%s "
                "event=tunnel_recovery_task_error "
                "tunnel_id=%s",
                self.local_node_label,
                tunnel_id.hex(),
            )
        finally:
            try:
                if result is not None:

                    if not self._is_recovery_switch_committed(
                            result.old_tunnel_id,
                            result.new_tunnel_id,
                    ):
                        if not reused_reserve:
                            await self._discard_failed_replacement(
                                result.old_tunnel_id,
                                result.new_tunnel_id,
                            )
                        else:
                            logger.warning(
                                "event=tunnel_pool_reserve_preserved "
                                "tunnel_id=%s",
                                result.new_tunnel_id.hex(),
                            )

            finally:
                self.cleanup_tunnel_resources()

    def _on_tunnel_recovery_done(
            self,
            tunnel_id: bytes,
            task: asyncio.Task,
    ) -> None:
        """Удаляет завершённую задачу восстановления."""

        current = self._tunnel_recovery_tasks.get(
            tunnel_id
        )

        if current is task:
            self._tunnel_recovery_tasks.pop(
                tunnel_id,
                None,
            )

            self._tunnel_recovery_peers.pop(
                tunnel_id,
                None,
            )

        if task.cancelled():
            return

        error = task.exception()

        if error is not None:
            logger.error(
                "local_node=%s "
                "event=tunnel_recovery_unhandled_error "
                "tunnel_id=%s error_type=%s",
                self.local_node_label,
                tunnel_id.hex(),
                type(error).__name__,
            )

    def _schedule_tunnel_recoveries(self) -> None:
        """Запускает восстановление деградировавших туннелей."""

        if (
                not self.ake_enabled
                or self.tunnel_recovery_controller is None
                or self.tunnel_switcher is None
        ):
            return

        self.tunnel_recovery_controller.cleanup()

        entries = self.tunnel_storage.entries(
            state=TunnelState.DEGRADED,
            role=TunnelRole.SOURCE,
        )

        for entry in entries:

            if (
                    len(self._tunnel_recovery_tasks)
                    >= self.config.alpha
            ):
                break

            tunnel_id = entry.tunnel_id

            peer_node_id = (
                entry.tunnel.route.destination_node_id
            )
            if peer_node_id in getattr(
                    self,
                    "_pool_sending_peers",
                    set(),
            ):
                continue

            if entry.is_expired():
                continue

            if self.is_tunnel_recovering(tunnel_id):
                continue

            if peer_node_id in (
                    self._tunnel_recovery_peers.values()
            ):
                continue

            if peer_node_id in self._app_retry_tasks:
                continue

            if peer_node_id in self._tunnel_pool_tasks:
                continue

            if self.is_tunnel_pool_refilling(peer_node_id):
                continue

            if self.tunnel_switcher.is_switching_peer(
                    peer_node_id
            ):
                continue

            if (
                    self.app_manager is not None
                    and self.app_manager.is_retrying(
                peer_node_id
            )
            ):
                continue

            if self.tunnel_switcher.get_replacement(
                    tunnel_id
            ) is not None:
                continue

            if not self.tunnel_recovery_controller.can_attempt(
                    tunnel_id
            ):
                continue

            task = asyncio.create_task(
                self._recover_degraded_tunnel(
                    tunnel_id
                ),
                name=(
                    f"tunnel-recovery-"
                    f"{tunnel_id.hex()}"
                ),
            )

            self._tunnel_recovery_tasks[tunnel_id] = task

            self._tunnel_recovery_peers[
                tunnel_id
            ] = peer_node_id

            task.add_done_callback(
                lambda completed, tid=tunnel_id:
                self._on_tunnel_recovery_done(
                    tid,
                    completed,
                )
            )

            logger.info(
                "local_node=%s "
                "event=tunnel_recovery_scheduled "
                "tunnel_id=%s",
                self.local_node_label,
                tunnel_id.hex(),
            )

    def _is_recovery_switch_committed(
            self,
            old_tunnel_id: bytes,
            new_tunnel_id: bytes,
    ) -> bool:
        """Проверяет, было ли сохранено переключение."""

        if self.tunnel_switcher is None:
            return False

        replacement = self.tunnel_switcher.get_replacement(
            old_tunnel_id
        )

        return (
                replacement is not None
                and replacement.new_tunnel_id == new_tunnel_id
        )

    async def _discard_failed_replacement(
            self,
            old_tunnel_id: bytes,
            new_tunnel_id: bytes,
    ) -> None:
        """Закрывает туннель при неудачном переключении."""

        if self._is_recovery_switch_committed(
                old_tunnel_id,
                new_tunnel_id,
        ):
            return

        if self.tunnel_recovery_controller is not None:
            self.tunnel_recovery_controller.mark_switch_failed(
                old_tunnel_id,
                new_tunnel_id,
            )

        try:

            if self.tunnel_storage.get(new_tunnel_id) is not None:
                await self.close_tunnel(
                    new_tunnel_id,
                    reason="recovery_switch_failed",
                )

        except asyncio.CancelledError:
            raise

        except Exception:

            logger.exception(
                "event=tunnel_replacement_close_failed "
                "old_tunnel_id=%s new_tunnel_id=%s",
                old_tunnel_id.hex(),
                new_tunnel_id.hex(),
            )

        finally:

            entry = self.tunnel_storage.get(
                new_tunnel_id
            )

            if entry is not None:

                machine = entry.state_machine

                if entry.state in (
                        TunnelState.BUILDING,
                        TunnelState.ACTIVE,
                        TunnelState.DEGRADED,
                ):
                    machine.begin_close(
                        "recovery_switch_failed"
                    )

                if entry.state == TunnelState.CLOSING:
                    machine.finish_close(
                        "recovery_cleanup_completed"
                    )

                if entry.state == TunnelState.DEAD:
                    self.tunnel_storage.remove(
                        new_tunnel_id
                    )

            self.cleanup_tunnel_resources()

            logger.info(
                "event=tunnel_failed_replacement_discarded "
                "old_tunnel_id=%s new_tunnel_id=%s",
                old_tunnel_id.hex(),
                new_tunnel_id.hex(),
            )

    def _resolve_app_tunnel_id(
            self,
            tunnel_id: bytes,
    ) -> bytes:
        """Определяет актуальный туннель для отправки сообщения."""

        resolved_id = self.resolve_tunnel_id(
            tunnel_id
        )

        entry = self.tunnel_storage.get(
            resolved_id
        )

        if entry is None:
            raise ApplicationMessageError(
                "Tunnel not found"
            )

        if entry.role not in (
                TunnelRole.SOURCE,
                TunnelRole.DESTINATION,
        ):
            raise ApplicationMessageError(
                "Application messages require a tunnel endpoint"
            )

        if not entry.is_active:
            raise ApplicationMessageError(
                "Tunnel is not active"
            )

        if not self.is_tunnel_e2e_established(
                resolved_id
        ):
            raise ApplicationMessageError(
                "Established E2E session is required"
            )

        if resolved_id != tunnel_id:
            logger.info(
                "local_node=%s "
                "event=app_message_tunnel_redirected "
                "old_tunnel_id=%s "
                "new_tunnel_id=%s",
                self.local_node_label,
                tunnel_id.hex(),
                resolved_id.hex(),
            )

        return resolved_id

    def _get_app_retry_peer(
        self,
        entry,
    ) -> bytes | None:
        """Определяет удалённую сторону туннеля."""

        route = entry.tunnel.route

        if entry.role == TunnelRole.SOURCE:
            return route.destination_node_id

        if entry.role == TunnelRole.DESTINATION:
            return route.source_node_id

        return None


    def _can_schedule_app_retry(
        self,
        entry,
        peer_node_id: bytes,
    ) -> bool:
        """Проверяет возможность повторной отправки."""

        if self.app_manager is None:
            return False

        if not entry.is_active:
            return False

        tunnel_id = entry.tunnel_id
        if peer_node_id in getattr(
                self,
                "_pool_sending_peers",
                set(),
        ):
            return False

        if peer_node_id in self._app_retry_tasks:
            return False

        if peer_node_id in self._tunnel_pool_tasks:
            return False

        if self.is_tunnel_pool_refilling(peer_node_id):
            return False

        if peer_node_id in (
            self._tunnel_recovery_peers.values()
        ):
            return False

        if (
            self.tunnel_switcher is not None
            and self.tunnel_switcher.is_switching_peer(
                peer_node_id
            )
        ):
            return False

        if self.app_manager.is_retrying(
            peer_node_id
        ):
            return False

        if self.app_manager.has_pending_for_peer(
            peer_node_id
        ):
            return False

        if not self.is_tunnel_e2e_established(
            tunnel_id
        ):
            return False

        failures = self._app_retry_failures.get(
            tunnel_id,
            0,
        )

        if failures >= self._app_retry_max_failures:
            return False

        next_attempt = self._app_retry_next_at.get(
            tunnel_id,
            0.0,
        )

        if time.monotonic() < next_attempt:
            return False

        return self.app_manager.has_unconfirmed_messages(
            peer_node_id
        )


    def _record_app_retry_result(
        self,
        tunnel_id: bytes,
        *,
        successful: bool,
    ) -> None:
        """Обновляет состояние повторных отправок."""

        self._app_retry_next_at[tunnel_id] = (
            time.monotonic()
            + self.config.tunnel_health_check_interval
        )

        if successful:

            self._app_retry_failures.pop(
                tunnel_id,
                None,
            )

            return

        failures = (
            self._app_retry_failures.get(
                tunnel_id,
                0,
            ) + 1
        )

        self._app_retry_failures[
            tunnel_id
        ] = failures

        logger.warning(
            "event=app_background_retry_failure "
            "tunnel_id=%s failures=%d limit=%d",
            tunnel_id.hex(),
            failures,
            self._app_retry_max_failures,
        )

        if failures >= self._app_retry_max_failures:

            logger.warning(
                "event=app_background_retry_exhausted "
                "tunnel_id=%s",
                tunnel_id.hex(),
            )


    async def _run_app_retry(
        self,
        tunnel_id: bytes,
        peer_node_id: bytes,
    ) -> None:
        """Обрабатывает одну порцию очереди сообщений."""

        if self.app_manager is None:
            return

        entry = self.tunnel_storage.get(
            tunnel_id
        )

        if entry is None or not entry.is_active:
            return

        if not self.is_tunnel_e2e_established(
            tunnel_id
        ):
            return

        if self.app_manager.has_pending_for_peer(
            peer_node_id
        ):
            return

        try:

            result = await self.app_manager.retry_unconfirmed(
                tunnel_id,
                limit=self._app_retry_batch_size,
            )

            remaining = (
                self.app_manager.has_unconfirmed_messages(
                    peer_node_id
                )
            )

            successful = (
                not result.failed_ids
                and (
                    bool(result.delivered_ids)
                    or not remaining
                )
            )

            self._record_app_retry_result(
                tunnel_id,
                successful=successful,
            )

            logger.info(
                "event=app_background_retry_completed "
                "tunnel_id=%s recipient=%s "
                "delivered=%d failed=%d skipped=%d "
                "remaining=%s",
                tunnel_id.hex(),
                peer_node_id.hex(),
                result.delivered_count,
                result.failed_count,
                result.skipped_count,
                remaining,
            )

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            self._record_app_retry_result(
                tunnel_id,
                successful=False,
            )

            logger.warning(
                "event=app_background_retry_error "
                "tunnel_id=%s error_type=%s",
                tunnel_id.hex(),
                type(exc).__name__,
            )

    def _on_app_retry_done(
        self,
        peer_node_id: bytes,
        task: asyncio.Task,
    ) -> None:
        """Удаляет завершённую задачу отправки."""

        current = self._app_retry_tasks.get(
            peer_node_id
        )

        if current is task:

            self._app_retry_tasks.pop(
                peer_node_id,
                None,
            )

        if task.cancelled():
            return

        error = task.exception()

        if error is not None:

            logger.error(
                "event=app_background_retry_unhandled_error "
                "recipient=%s error_type=%s",
                peer_node_id.hex(),
                type(error).__name__,
            )
    def _schedule_app_retries(self) -> None:
        """Планирует повторную отправку сообщений."""

        if (
            not self.ake_enabled
            or self.app_manager is None
        ):
            return

        entries = self.tunnel_storage.active_entries()

        for entry in entries:

            if (
                len(self._app_retry_tasks)
                >= self.config.alpha
            ):
                break

            peer_node_id = self._get_app_retry_peer(
                entry
            )

            if peer_node_id is None:
                continue

            if not self._can_schedule_app_retry(
                entry,
                peer_node_id,
            ):
                continue

            tunnel_id = entry.tunnel_id

            task = asyncio.create_task(
                self._run_app_retry(
                    tunnel_id,
                    peer_node_id,
                ),
                name=(
                    f"app-retry-"
                    f"{peer_node_id.hex()}"
                ),
            )

            self._app_retry_tasks[
                peer_node_id
            ] = task

            task.add_done_callback(
                lambda completed, peer=peer_node_id:
                self._on_app_retry_done(
                    peer,
                    completed,
                )
            )

            logger.info(
                "event=app_background_retry_scheduled "
                "tunnel_id=%s recipient=%s",
                tunnel_id.hex(),
                peer_node_id.hex(),
            )


    def _cleanup_app_retry_statuses(self) -> None:
        """Удаляет счётчики завершённых туннелей."""

        tunnel_ids = (
            set(self._app_retry_failures)
            | set(self._app_retry_next_at)
        )

        for tunnel_id in tunnel_ids:

            entry = self.tunnel_storage.get(
                tunnel_id
            )

            if entry is not None and entry.is_active:
                continue

            self._app_retry_failures.pop(
                tunnel_id,
                None,
            )

            self._app_retry_next_at.pop(
                tunnel_id,
                None,
            )

    def register_tunnel_pool(
            self,
            destination_node_id: bytes,
    ) -> bool:
        """Регистрирует пул туннелей до получателя."""

        if self.tunnel_pool is None:
            raise TunnelPoolError(
                "Tunnel pools require AKE transport"
            )

        return self.tunnel_pool.register(
            destination_node_id
        )

    def unregister_tunnel_pool(
            self,
            destination_node_id: bytes,
    ) -> bool:
        """Прекращает обслуживание пула."""

        if self.tunnel_pool is None:
            raise TunnelPoolError(
                "Tunnel pools require AKE transport"
            )

        return self.tunnel_pool.unregister(
            destination_node_id
        )

    def get_tunnel_pool_status(
            self,
            destination_node_id: bytes,
    ) -> TunnelPoolStatus:
        """Возвращает состояние пула."""

        if self.tunnel_pool is None:
            raise TunnelPoolError(
                "Tunnel pools require AKE transport"
            )

        return self.tunnel_pool.get_status(
            destination_node_id
        )

    def is_tunnel_pool_refilling(
            self,
            destination_node_id: bytes,
    ) -> bool:
        """Проверяет выполнение пополнения."""

        if self.tunnel_pool_controller is None:
            return False

        return self.tunnel_pool_controller.is_refilling(
            destination_node_id
        )

    async def refill_tunnel_pool(
            self,
            destination_node_id: bytes,
    ) -> PoolRefillResult:
        """Пополняет зарегистрированный пул."""

        if self.tunnel_pool_controller is None:
            raise TunnelPoolError(
                "Tunnel pools require AKE transport"
            )

        if destination_node_id in (
                self._tunnel_recovery_peers.values()
        ):
            raise TunnelPoolError(
                "Tunnel recovery is already running"
            )

        if (
                self.tunnel_switcher is not None
                and self.tunnel_switcher.is_switching_peer(
            destination_node_id
        )
        ):
            raise TunnelPoolError(
                "Tunnel switching is already running"
            )

        if destination_node_id in self._app_retry_tasks:
            raise TunnelPoolError(
                "Application retry is already running"
            )

        if self.app_manager is not None:
            if self.app_manager.is_retrying(
                destination_node_id
            ):
                raise TunnelPoolError(
                    "Application retry is already running"
                )

            if self.app_manager.has_pending_for_peer(
                destination_node_id
            ):
                raise TunnelPoolError(
                    "Application messages are pending"
                )

        return await self.tunnel_pool_controller.refill(
            destination_node_id
        )

    def select_pool_tunnel(
            self,
            destination_node_id: bytes,
            *,
            excluded_tunnel_ids: set[bytes] | None = None,
    ) -> bytes | None:
        """Выбирает рабочий туннель из пула."""

        if self.tunnel_pool is None:
            raise TunnelPoolError(
                "Tunnel pools require AKE transport"
            )

        return self.tunnel_pool.select_tunnel(
            destination_node_id,
            excluded_tunnel_ids=excluded_tunnel_ids,
        )

    def _mark_pool_tunnel_failed(
            self,
            tunnel_id: bytes,
            *,
            reason: str = "pool_delivery_failed",
    ) -> None:
        """Исключает неисправный туннель из рабочего пула."""

        entry = self.tunnel_storage.get(
            tunnel_id
        )

        if entry is None:
            return

        if entry.role != TunnelRole.SOURCE:
            return

        if entry.state != TunnelState.ACTIVE:
            return

        if entry.is_expired():
            return

        entry.state_machine.mark_degraded(
            reason
        )

        if self.e2e_sessions is not None:

            self.e2e_sessions.fail(
                tunnel_id
            )

        self.cleanup_tunnel_resources()

        logger.warning(
            "local_node=%s "
            "event=tunnel_pool_tunnel_degraded "
            "tunnel_id=%s reason=%s",
            self.local_node_label,
            tunnel_id.hex(),
            reason,
        )

    async def send_pool_message(
            self,
            destination_node_id: bytes,
            content: bytes,
            *,
            message_id: bytes | None = None,
    ) -> dict:
        """Отправляет сообщение с переключением на резерв."""

        if (
                not self.ake_enabled
                or self.tunnel_pool is None
                or self.app_manager is None
        ):
            raise TunnelPoolError(
                "Secure tunnel pool is unavailable"
            )

        if not self.tunnel_pool.is_registered(
                destination_node_id
        ):
            raise TunnelPoolError(
                "Destination is not registered"
            )

        # MessageID создаётся один раз для всех попыток.
        if message_id is None:
            message_id = secrets.token_bytes(16)

        if (
                not isinstance(message_id, bytes)
                or len(message_id) != 16
        ):
            raise ApplicationMessageError(
                "MessageID must be 16 bytes"
            )

        # Не допускаем параллельного переключения
        # нескольких отправок одному получателю.
        if destination_node_id in self._pool_sending_peers:
            raise TunnelPoolError(
                "Pool message delivery is already running"
            )

        if self.app_manager.is_retrying(
                destination_node_id
        ):
            raise TunnelPoolError(
                "Application retry is already running"
            )

        self._pool_sending_peers.add(
            destination_node_id
        )

        attempted_ids: set[bytes] = set()

        last_error: Exception | None = None

        try:

            initial_status = self.get_tunnel_pool_status(
                destination_node_id
            )

            # Ограничиваем число попыток количеством
            # доступных туннелей на начало операции.
            max_attempts = initial_status.active_count

            if max_attempts == 0:
                raise TunnelPoolError(
                    "No active secure tunnel in pool"
                )

            for attempt in range(1, max_attempts + 1):

                tunnel_id = self.select_pool_tunnel(
                    destination_node_id,
                    excluded_tunnel_ids=attempted_ids,
                )

                if tunnel_id is None:
                    break

                attempted_ids.add(
                    tunnel_id
                )

                logger.info(
                    "local_node=%s "
                    "event=tunnel_pool_send_attempt "
                    "destination=%s tunnel_id=%s "
                    "message_id=%s attempt=%d",
                    self.local_node_label,
                    destination_node_id.hex(),
                    tunnel_id.hex(),
                    message_id.hex(),
                    attempt,
                )

                try:

                    ack = await self.send_app_message(
                        tunnel_id,
                        content,
                        message_id=message_id,
                    )

                    logger.info(
                        "event=tunnel_pool_send_success "
                        "tunnel_id=%s message_id=%s "
                        "attempt=%d",
                        tunnel_id.hex(),
                        message_id.hex(),
                        attempt,
                    )

                    return ack

                except asyncio.CancelledError:
                    raise

                except (
                        TunnelDataError,
                        ApplicationAckTimeout,
                        E2EError,
                        RpcError,
                        OSError,
                        TimeoutError,
                ) as exc:

                    last_error = exc

                    self._mark_pool_tunnel_failed(
                        tunnel_id,
                        reason="pool_delivery_failed",
                    )

                    logger.warning(
                        "event=tunnel_pool_send_failed "
                        "tunnel_id=%s message_id=%s "
                        "attempt=%d error_type=%s",
                        tunnel_id.hex(),
                        message_id.hex(),
                        attempt,
                        type(exc).__name__,
                    )

                    # Следующая итерация использует
                    # другой защищённый туннель.
                    continue

            logger.warning(
                "event=tunnel_pool_send_exhausted "
                "destination=%s message_id=%s "
                "attempted=%d",
                destination_node_id.hex(),
                message_id.hex(),
                len(attempted_ids),
            )

            if last_error is not None:
                raise last_error

            raise TunnelPoolError(
                "No usable reserve tunnel remains"
            )

        finally:

            self._pool_sending_peers.discard(
                destination_node_id
            )

            self.cleanup_tunnel_resources()
    async def _run_tunnel_pool_refill(
        self,
        destination_node_id: bytes,
    ) -> None:
        """Пополняет пул в фоновой задаче."""

        try:
            result = await self.refill_tunnel_pool(
                destination_node_id
            )

            logger.info(
                "event=tunnel_pool_background_refill "
                "destination=%s created=%d ready=%s",
                destination_node_id.hex(),
                result.created_count,
                result.is_ready,
            )

        except asyncio.CancelledError:
            raise

        except Exception:
            logger.exception(
                "event=tunnel_pool_background_refill_error "
                "destination=%s",
                destination_node_id.hex(),
            )

        finally:
            self.cleanup_tunnel_resources()

    def _on_tunnel_pool_refill_done(
        self,
        destination_node_id: bytes,
        task: asyncio.Task,
    ) -> None:
        """Удаляет завершённую задачу пополнения."""

        current = self._tunnel_pool_tasks.get(
            destination_node_id
        )

        if current is task:
            self._tunnel_pool_tasks.pop(
                destination_node_id,
                None,
            )

        if task.cancelled():
            return

        error = task.exception()

        if error is not None:
            logger.error(
                "event=tunnel_pool_unhandled_error "
                "destination=%s error_type=%s",
                destination_node_id.hex(),
                type(error).__name__,
            )

    def _schedule_tunnel_pool_refills(self) -> None:
        """Планирует автоматическое пополнение пулов."""

        if (
            not self.ake_enabled
            or self.tunnel_pool is None
            or self.tunnel_pool_controller is None
        ):
            return

        self.tunnel_pool.cleanup()
        self.tunnel_pool_controller.cleanup()

        for destination in self.tunnel_pool.destinations:

            if destination in getattr(
                    self,
                    "_pool_sending_peers",
                    set(),
            ):
                continue

            if (
                len(self._tunnel_pool_tasks)
                >= self.config.alpha
            ):
                break

            if destination in self._tunnel_pool_tasks:
                continue

            if destination in self._tunnel_recovery_peers.values():
                continue

            if destination in self._app_retry_tasks:
                continue

            if (
                self.tunnel_switcher is not None
                and self.tunnel_switcher.is_switching_peer(
                    destination
                )
            ):
                continue

            if self.app_manager is not None:
                if self.app_manager.is_retrying(destination):
                    continue

                if self.app_manager.has_pending_for_peer(
                    destination
                ):
                    continue

            if not self.tunnel_pool_controller.can_refill(
                destination
            ):
                continue

            task = asyncio.create_task(
                self._run_tunnel_pool_refill(destination),
                name=f"tunnel-pool-{destination.hex()}",
            )

            self._tunnel_pool_tasks[destination] = task

            task.add_done_callback(
                lambda completed, peer=destination:
                self._on_tunnel_pool_refill_done(
                    peer,
                    completed,
                )
            )

            logger.info(
                "event=tunnel_pool_refill_scheduled "
                "destination=%s",
                destination.hex(),
            )

