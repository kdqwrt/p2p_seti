from __future__ import annotations

import asyncio
import logging
import shlex

from p2p.node.node import Node
from p2p.tunnel.storage import TunnelRole
from p2p.tunnel.app_storage import MessageStatus
import time

from p2p.dht.alias_records import (
    create_alias_record,
    alias_record_key,
    UINT64_MAX,
)
from datetime import datetime

from p2p.tunnel.app_storage import MessageDirection

logger = logging.getLogger(__name__)


class NodeConsole:
    """Интерактивный интерфейс P2P-узла."""

    def __init__(self, node: Node) -> None:

        self.node = node
        self.running = False

        self.commands = {
            "help": self._help,
            "status": self._status,
            "tunnels": self._tunnels,
            "connect": self._connect,
            "pool": self._pool,
            "close": self._close,
            "send": self._send,
            "sendto": self._sendto,
            "alias": self._alias,
            "sendalias": self._sendalias,
            "exit": self._exit,
            "quit": self._exit,
            "history": self._history,
            "route": self._route,
            "health": self._health,
            "peers": self._peers,
        }

        self.node.set_app_delivery_handler(
            self._receive_message
        )

    async def run(self) -> None:
        """Запускает интерактивную консоль."""

        self.running = True

        print()
        print("=" * 60)
        print("Secure P2P Overlay")
        print("Interactive node console")
        print("=" * 60)

        print(
            f"NodeID: {self.node.identity.node_id.hex()}"
        )

        print(
            f"Transport: {self.node.config.transport_mode}"
        )

        print(
            f"Address: {self.node.config.listen_host}:"
            f"{self.node.config.listen_port}"
        )

        print()
        print("Enter 'help' to display available commands.")
        print()

        try:

            while self.running:

                try:

                    # Ввод не блокирует сетевые задачи asyncio.
                    line = await asyncio.to_thread(
                        input,
                        "p2p> ",
                    )

                except EOFError:
                    break

                await self.execute(line)

        finally:
            self.running = False

    async def execute(self, line: str) -> None:
        """Разбирает и выполняет пользовательскую команду."""

        if not line.strip():
            return

        try:
            parts = shlex.split(line)

        except ValueError as exc:

            print(f"Invalid command: {exc}")

            return

        command = parts[0].lower()
        args = parts[1:]

        handler = self.commands.get(command)

        if handler is None:

            print(f"Unknown command: {command}")
            print("Enter 'help' for available commands.")

            return

        try:

            await handler(args)

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            print(f"Error: {exc}")

            logger.warning(
                "event=console_command_failed "
                "command=%s error_type=%s",
                command,
                type(exc).__name__,
            )

    @staticmethod
    def _require_no_args(args: list[str]) -> None:

        if args:

            raise ValueError(
                "This command does not accept arguments"
            )

    async def _help(
            self,
            args: list[str],
    ) -> None:

        self._require_no_args(args)

        print()
        print("Available commands:")
        print()

        print("  help")
        print("      Show available commands")

        print("  status")
        print("      Show local node status")

        print("  tunnels")
        print("      Show local tunnels")

        print("  connect <NodeID>")
        print("      Establish secure E2E tunnel")

        print("  pool create <NodeID>")
        print("      Register automatic tunnel pool")

        print("  pool status <NodeID>")
        print("      Show tunnel pool status")

        print("  pool remove <NodeID>")
        print("      Disable pool maintenance")

        print("  close <TunnelID>")
        print("      Close local source tunnel")

        print('  send <TunnelID> "message"')
        print("      Send message through a tunnel")

        print('  sendto <NodeID> "message"')
        print("      Send message through a pool")

        print("  alias publish <name>")
        print("      Publish signed alias through DHT")

        print("  alias resolve <name>")
        print("      Resolve alias using DHT")

        print('  sendalias <name> "message"')
        print("      Send message using alias")

        print("  history [NodeID]")
        print("      Show message history")

        print("  route <TunnelID>")
        print("      Show tunnel route")

        print("  health <TunnelID>")
        print("      Check tunnel availability")

        print("  peers")
        print("      Show known routing contacts")

        print("  exit / quit")
        print("      Stop the node")

        print()
    async def _status(self, args: list[str]) -> None:

        self._require_no_args(args)

        config = self.node.config

        print()
        print("Local node status")
        print("-" * 60)

        print(
            f"NodeID: {self.node.identity.node_id.hex()}"
        )

        print(
            f"Address: {config.listen_host}:"
            f"{config.listen_port}"
        )

        print(
            f"Transport: {config.transport_mode}"
        )

        print(
            f"Protocol version: {config.protocol_version}"
        )

        print(
            f"K: {config.k_bucket_size}"
        )

        print(
            f"Alpha: {config.alpha}"
        )

        print(
            f"Routing contacts: "
            f"{self.node.routing_table.size()}"
        )

        print(
            f"AKE enabled: {self.node.ake_enabled}"
        )

        print(
            f"Secure transport: {self.node.secure_transport}"
        )

        print(
            f"Local tunnels: {len(self.node.tunnel_storage)}"
        )

        print(
            f"Active tunnels: "
            f"{len(self.node.tunnel_storage.active_entries())}"
        )

        print(
            f"Configured relay count: "
            f"{config.tunnel_relay_count}"
        )

        print(
            f"Configured pool size: "
            f"{config.tunnel_pool_size}"
        )

        print("-" * 60)
        print()

    async def _tunnels(self, args: list[str]) -> None:

        self._require_no_args(args)

        entries = self.node.tunnel_storage.entries()

        if not entries:

            print("No local tunnels.")

            return

        print()
        print("Local tunnels")
        print("=" * 60)

        for index, entry in enumerate(entries, start=1):

            tunnel = entry.tunnel
            route = tunnel.route

            e2e_ready = (
                self.node.is_tunnel_e2e_established(
                    tunnel.tunnel_id
                )
            )

            print(f"Tunnel #{index}")

            print(
                f"  TunnelID: {tunnel.tunnel_id.hex()}"
            )

            print(
                f"  State: {entry.state.value}"
            )

            print(
                f"  Role: {entry.role.value}"
            )

            print(
                f"  Source: {route.source_node_id.hex()}"
            )

            print(
                f"  Destination: "
                f"{route.destination_node_id.hex()}"
            )

            print(
                f"  Relays: {route.relay_count}"
            )

            print(
                f"  Hops: {route.hop_count}"
            )

            print(
                f"  Remaining TTL: "
                f"{entry.remaining_ttl():.1f} s"
            )

            print(
                f"  E2E established: {e2e_ready}"
            )

            print("-" * 60)

        print()

    async def _exit(self, args: list[str]) -> None:

        self._require_no_args(args)

        print("Stopping node...")

        self.running = False

    @staticmethod
    def _parse_hex_id(
            value: str,
            size: int,
            name: str,
    ) -> bytes:

        if len(value) != size * 2:
            raise ValueError(
                f"{name} must contain "
                f"{size * 2} hexadecimal characters"
            )

        try:
            result = bytes.fromhex(value)

        except ValueError as exc:

            raise ValueError(
                f"Invalid {name}"
            ) from exc

        if len(result) != size:
            raise ValueError(
                f"Invalid {name} length"
            )

        return result

    def _require_ake(self) -> None:

        if not self.node.ake_enabled:

            raise ValueError(
                "This command requires AKE transport"
            )

    def _parse_node_id(self, value: str) -> bytes:

        node_id = self._parse_hex_id(
            value,
            32,
            "NodeID",
        )

        if node_id == self.node.identity.node_id:

            raise ValueError(
                "Cannot connect to local node"
            )

        return node_id

    def _parse_tunnel_id(self, value: str) -> bytes:

        return self._parse_hex_id(
            value,
            16,
            "TunnelID",
        )

    async def _connect(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) != 1:

            raise ValueError(
                "Usage: connect <NodeID>"
            )

        destination = self._parse_node_id(
            args[0]
        )

        print("Building secure tunnel...")

        tunnel = await self.node.build_tunnel(
            destination
        )

        try:

            print("Establishing E2E session...")

            await self.node.establish_tunnel_e2e(
                tunnel.tunnel_id
            )

        except BaseException:

            try:

                await self.node.close_tunnel(
                    tunnel.tunnel_id,
                    reason="console_e2e_failed",
                )

            except Exception:

                logger.warning(
                    "event=console_tunnel_cleanup_failed "
                    "tunnel_id=%s",
                    tunnel.tunnel_id.hex(),
                )

            raise

        print()
        print("Secure tunnel established")
        print("-" * 60)

        print(
            f"TunnelID: {tunnel.tunnel_id.hex()}"
        )

        print(
            f"Destination: {destination.hex()}"
        )

        print(
            f"Relays: {tunnel.route.relay_count}"
        )

        print(
            f"Hops: {tunnel.route.hop_count}"
        )

        print("State: ACTIVE")
        print("E2E: established")

        print()
        print("Route:")

        for index, node_id in enumerate(
                tunnel.route.nodes
        ):

            if index == 0:
                role = "SOURCE"

            elif index == tunnel.route.hop_count:
                role = "DESTINATION"

            else:
                role = f"RELAY {index}"

            print(
                f"  {role}: {node_id.hex()}"
            )

        print("-" * 60)

    async def _pool(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) != 2:

            raise ValueError(
                "Usage: pool "
                "<create|status|remove> <NodeID>"
            )

        action = args[0].lower()

        if action not in (
                "create",
                "status",
                "remove",
        ):

            raise ValueError(
                "Unknown pool action"
            )

        destination = self._parse_node_id(
            args[1]
        )

        if action == "create":

            created = self.node.register_tunnel_pool(
                destination
            )

            if created:

                print(
                    "Pool registered successfully."
                )

                print(
                    "Automatic tunnel creation enabled."
                )

            else:

                print(
                    "Pool is already registered."
                )

            self._print_pool_status(
                destination
            )

        elif action == "status":

            self._print_pool_status(
                destination
            )

        elif action == "remove":

            removed = (
                self.node.unregister_tunnel_pool(
                    destination
                )
            )

            if removed:

                print(
                    "Automatic pool maintenance disabled."
                )

                print(
                    "Existing tunnels remain available."
                )

            else:

                print("Pool is not registered.")

    def _print_pool_status(
            self,
            destination: bytes,
    ) -> None:

        status = self.node.get_tunnel_pool_status(
            destination
        )

        print()
        print("Tunnel pool status")
        print("=" * 60)

        print(
            f"Destination: {destination.hex()}"
        )

        print(
            f"Target size: {status.target_size}"
        )

        print(
            f"Active tunnels: {status.active_count}"
        )

        print(
            f"Missing tunnels: {status.missing_count}"
        )

        print(
            f"Ready: {status.is_ready}"
        )

        print(
            f"Available: {status.is_available}"
        )

        print(
            "Refilling: "
            f"{self.node.is_tunnel_pool_refilling(destination)}"
        )

        print()

        for tunnel_id in status.active_tunnel_ids:

            role = (
                "PRIMARY"
                if tunnel_id == status.primary_tunnel_id
                else "STANDBY"
            )

            print(
                f"  [{role}] {tunnel_id.hex()}"
            )

        print("=" * 60)


    async def _close(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) != 1:

            raise ValueError(
                "Usage: close <TunnelID>"
            )

        tunnel_id = self._parse_tunnel_id(
            args[0]
        )

        entry = self.node.tunnel_storage.get(
            tunnel_id
        )

        if entry is None:

            raise ValueError(
                "Tunnel not found"
            )

        if entry.role != TunnelRole.SOURCE:

            raise ValueError(
                "Only tunnel source can close the tunnel"
            )

        print("Closing tunnel...")

        confirmed = await self.node.close_tunnel(
            tunnel_id,
            reason="console_close_requested",
        )

        print(
            f"TunnelID: {tunnel_id.hex()}"
        )

        if confirmed:

            print(
                "Tunnel closed successfully."
            )

        else:

            print(
                "Remote tunnel closure was not confirmed."
            )

    async def _receive_message(
            self,
            entry,
            message: dict,
    ) -> bool:
        """Отображает входящее сообщение."""

        content = message["content"].decode(
            "utf-8",
            errors="replace",
        )

        print()
        print("=" * 60)
        print("INCOMING MESSAGE")
        print("-" * 60)

        print(
            f"From: "
            f"{message['sender_node_id'].hex()}"
        )

        print(
            f"MessageID: "
            f"{message['message_id'].hex()}"
        )

        print(
            f"TunnelID: "
            f"{entry.tunnel_id.hex()}"
        )

        print(
            f"Message: {content!r}"
        )

        print("=" * 60)
        print("p2p> ", end="", flush=True)

        return True

    @staticmethod
    def _parse_message(
            args: list[str],
    ) -> bytes:

        if not args:

            raise ValueError(
                "Message cannot be empty"
            )

        text = " ".join(args)

        if not text.strip():

            raise ValueError(
                "Message cannot be empty"
            )

        content = text.encode("utf-8")

        if len(content) > 48000:

            raise ValueError(
                "Message exceeds 48000 bytes"
            )

        return content

    @staticmethod
    def _print_ack(ack: dict) -> None:

        print()
        print("Message delivered successfully.")

        print(
            f"MessageID: "
            f"{ack['message_id'].hex()}"
        )

        print(
            f"Recipient: "
            f"{ack['sender_node_id'].hex()}"
        )

        print(
            f"Status: "
            f"{MessageStatus.DELIVERED.value}"
        )

        print()

    async def _send(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) < 2:

            raise ValueError(
                'Usage: send <TunnelID> "message"'
            )

        tunnel_id = self._parse_tunnel_id(
            args[0]
        )

        content = self._parse_message(
            args[1:]
        )

        print("Sending encrypted message...")

        ack = await self.node.send_app_message(
            tunnel_id,
            content,
        )

        self._print_ack(ack)

    async def _sendto(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) < 2:

            raise ValueError(
                'Usage: sendto <NodeID> "message"'
            )

        destination = self._parse_node_id(
            args[0]
        )

        content = self._parse_message(
            args[1:]
        )

        await self._send_to_destination(
            destination,
            content,
        )

    async def _send_to_destination(
            self,
            destination: bytes,
            content: bytes,
    ) -> None:

        if destination == self.node.identity.node_id:

            raise ValueError(
                "Cannot send a message to local node"
            )

        if self.node.tunnel_pool is None:

            raise ValueError(
                "Tunnel pool is unavailable"
            )

        if not self.node.tunnel_pool.is_registered(
                destination
        ):

            raise ValueError(
                "Register a pool using: "
                "pool create <NodeID>"
            )

        status = self.node.get_tunnel_pool_status(
            destination
        )

        if not status.is_available:

            raise ValueError(
                "No secure tunnel is available. "
                "Check pool status."
            )

        print(
            "Sending encrypted message "
            "through tunnel pool..."
        )

        ack = await self.node.send_pool_message(
            destination,
            content,
        )

        self._print_ack(ack)

    async def _resolve_alias(
            self,
            alias: str,
    ) -> bytes:
        """Разрешает псевдоним через DHT."""

        records = await self.node.lookup_alias(
            alias
        )

        owners = {
            record.node_id
            for record in records
        }

        if not owners:

            raise ValueError(
                f"Alias not found: {alias}"
            )

        if len(owners) != 1:

            print("Alias has multiple owners:")

            for node_id in sorted(owners):

                print(
                    f"  {node_id.hex()}"
                )

            raise ValueError(
                "Ambiguous alias. Use explicit NodeID."
            )

        node_id = next(iter(owners))


        return node_id

    async def _alias(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) != 2:
            raise ValueError(
                "Usage: alias "
                "<publish|resolve> <name>"
            )

        action = args[0].lower()
        alias = args[1]

        if action == "publish":

            await self._publish_alias(alias)

        elif action == "resolve":

            print("Resolving alias through DHT...")

            node_id = await self._resolve_alias(
                alias
            )

            print()
            print(f"Alias: {alias}")

            print(
                f"NodeID: {node_id.hex()}"
            )

        else:

            raise ValueError(
                "Unknown alias action"
            )

    async def _sendalias(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) < 2:

            raise ValueError(
                'Usage: sendalias <name> "message"'
            )

        alias = args[0]

        content = self._parse_message(
            args[1:]
        )

        print("Resolving recipient...")

        destination = await self._resolve_alias(
            alias
        )

        print(
            f"Resolved NodeID: "
            f"{destination.hex()}"
        )

        await self._send_to_destination(
            destination,
            content,
        )

    async def _publish_alias(
            self,
            alias: str,
    ) -> None:
        """Создаёт и публикует подписанный псевдоним."""

        key = alias_record_key(alias)

        registry = self.node.published_alias_registry

        async with self.node._alias_refresh_lock:

            # Получаем существующую локальную запись.
            stored = await registry.get_stored(key)

            # Проверяем незавершённую публикацию.
            pending = await registry.get_pending(key)

            # Получаем записи из распределённой сети.
            records = await self.node.lookup_alias(alias)

            previous_versions = [
                record.sequence_number
                for record in records
                if record.node_id == self.node.identity.node_id
            ]

            if stored is not None:

                previous_versions.append(
                    stored.sequence_number
                )

            if pending is not None:

                previous_versions.append(
                    pending.sequence_number
                )

            # Используем возрастающую версию записи.
            sequence_number = max(
                [time.time_ns(), *previous_versions]
            ) + 1

            if sequence_number > UINT64_MAX:

                raise ValueError(
                    "Alias sequence number overflow"
                )

            record = create_alias_record(
                identity=self.node.identity,
                alias=alias,
                sequence_number=sequence_number,
                ttl_seconds=300,
            )

            print("Publishing signed alias through DHT...")

            # Сохраняем незавершённую публикацию.
            await registry.save_pending(record)

            result = await self.node.publish_alias(
                record
            )

            if result.successful:

                registered = await registry.get(key)

                if registered == record:

                    await registry.clear_pending(key)

        print()
        print("Alias publication result")
        print("-" * 60)

        print(f"Alias: {alias}")

        print(
            f"NodeID: {record.node_id.hex()}"
        )

        print(
            f"Sequence number: "
            f"{record.sequence_number}"
        )

        print("Signature: Ed25519")

        print(
            f"TTL: "
            f"{record.expires_at - record.issued_at} s"
        )

        print(
            f"Attempted replicas: {result.attempted}"
        )

        print(
            f"Confirmed replicas: {result.confirmed}"
        )

        print(
            f"Required confirmations: {result.required}"
        )

        print(
            f"Successful: {result.successful}"
        )

        print(
            f"Fully replicated: "
            f"{result.fully_replicated}"
        )

        print("-" * 60)

        if not result.successful:

            print(
                "Alias publication was not confirmed."
            )


    async def _history(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) > 1:

            raise ValueError(
                "Usage: history [NodeID]"
            )

        peer_node_id = (
            self._parse_node_id(args[0])
            if args
            else None
        )

        records = self.node.get_message_history(
            peer_node_id=peer_node_id,
            limit=100,
        )

        if not records:

            print("Message history is empty.")

            return

        print()
        print("Message history")
        print("=" * 60)

        for record in reversed(records):

            timestamp = datetime.fromtimestamp(
                record.timestamp_ms / 1000
            ).strftime("%Y-%m-%d %H:%M:%S")

            content = record.content.decode(
                "utf-8",
                errors="replace",
            )

            print(f"Time: {timestamp}")

            print(
                f"Direction: {record.direction.value}"
            )

            print(
                f"MessageID: {record.message_id.hex()}"
            )

            print(
                f"From: {record.sender_node_id.hex()}"
            )

            print(
                f"To: {record.recipient_node_id.hex()}"
            )

            print(
                f"Status: {record.status.value}"
            )

            print(f"Message: {content!r}")

            print("-" * 60)

        print(f"Total displayed: {len(records)}")


    async def _route(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) != 1:

            raise ValueError(
                "Usage: route <TunnelID>"
            )

        requested_id = self._parse_tunnel_id(
            args[0]
        )

        tunnel_id = self.node.resolve_tunnel_id(
            requested_id
        )

        entry = self.node.tunnel_storage.get(
            tunnel_id
        )

        if entry is None:

            raise ValueError(
                "Tunnel not found"
            )

        tunnel = entry.tunnel
        route = tunnel.route

        print()
        print("Tunnel route")
        print("=" * 60)

        if requested_id != tunnel_id:

            print(
                f"Original TunnelID: "
                f"{requested_id.hex()}"
            )

        print(
            f"TunnelID: {tunnel_id.hex()}"
        )

        print(
            f"State: {entry.state.value}"
        )

        print(
            f"Relay count: {route.relay_count}"
        )

        print(
            f"Hop count: {route.hop_count}"
        )

        print(
            f"Remaining TTL: "
            f"{entry.remaining_ttl():.1f} s"
        )

        print()

        for index, node_id in enumerate(route.nodes):

            if index == 0:
                role = "SOURCE"

            elif index == route.hop_count:
                role = "DESTINATION"

            else:
                role = f"RELAY {index}"

            local_marker = (
                " [LOCAL]"
                if node_id == self.node.identity.node_id
                else ""
            )

            print(
                f"{role}{local_marker}"
            )

            print(
                f"  {node_id.hex()}"
            )

            if index < route.hop_count:

                print("          |")
                print("          v")

        print("=" * 60)


    async def _health(
            self,
            args: list[str],
    ) -> None:

        self._require_ake()

        if len(args) != 1:

            raise ValueError(
                "Usage: health <TunnelID>"
            )

        tunnel_id = self._parse_tunnel_id(
            args[0]
        )

        tunnel_id = self.node.resolve_tunnel_id(
            tunnel_id
        )

        entry = self.node.tunnel_storage.get(
            tunnel_id
        )

        if entry is None:

            raise ValueError(
                "Tunnel not found"
            )

        if entry.role != TunnelRole.SOURCE:

            raise ValueError(
                "Only source can check tunnel health"
            )

        if not entry.is_active:

            raise ValueError(
                "Tunnel is not active"
            )

        print("Checking tunnel health...")

        started = time.perf_counter()

        available = await self.node.check_tunnel_health(
            tunnel_id
        )

        elapsed_ms = (
            time.perf_counter() - started
        ) * 1000

        print()
        print("Tunnel health")
        print("-" * 60)

        print(
            f"TunnelID: {tunnel_id.hex()}"
        )

        print(
            f"Available: {available}"
        )

        print(
            f"Probe duration: {elapsed_ms:.2f} ms"
        )

        print(
            f"E2E established: "
            f"{self.node.is_tunnel_e2e_established(tunnel_id)}"
        )

        status = self.node.get_tunnel_health_status(
            tunnel_id
        )

        if status is not None:

            print(
                f"Successful checks: "
                f"{status.successful_checks}"
            )

            print(
                f"Failed checks: "
                f"{status.failed_checks}"
            )

            print(
                f"Consecutive failures: "
                f"{status.consecutive_failures}"
            )

        print("-" * 60)

    async def _peers(
            self,
            args: list[str],
    ) -> None:

        self._require_no_args(args)

        routing_table = self.node.routing_table

        count = routing_table.size()

        if count == 0:

            print("No known peers.")

            return

        contacts = routing_table.closest(
            self.node.identity.node_id,
            limit=count,
        )

        print()
        print("Known peers")
        print("=" * 60)

        for index, contact in enumerate(
                contacts,
                start=1,
        ):

            print(f"Peer #{index}")

            print(
                f"  NodeID: {contact.node_id.hex()}"
            )

            print(
                f"  Address: "
                f"{contact.host}:{contact.port}"
            )

            print(
                f"  Identity: "
                f"{contact.identity_algorithm}"
            )

            print("-" * 60)

        print(
            f"Total known peers: {count}"
        )