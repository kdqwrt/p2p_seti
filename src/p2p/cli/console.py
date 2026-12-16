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
import json
import re
from pathlib import Path
from dataclasses import asdict
import hashlib
import secrets

from p2p.tunnel.app_storage import (
    MessageDirection,
)
from p2p.dht.records import (
    create_node_record,
    validate_node_record,
    node_record_key,
    MAX_TTL_SECONDS,
)
from p2p.protocol.contact import Contact, validate_contact
from p2p.tunnel.models import TunnelRoute
from p2p.tunnel.route_selector import SelectedRoute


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
            "connectroute": self._connectroute,
            "pool": self._pool,
            "close": self._close,
            "send": self._send,
            "sendto": self._sendto,
            "alias": self._alias,
            "sendalias": self._sendalias,
            "sendfile": self._sendfile,
            "sendfileto": self._sendfileto,
            "sendfilealias": self._sendfilealias,
            "files": self._files,
            "transfers": self._transfers,
            "filequota": self._filequota,
            "filetest": self._filetest,
            "filecheck": self._filecheck,
            "exit": self._exit,
            "quit": self._exit,
            "history": self._history,
            "route": self._route,
            "health": self._health,
            "peers": self._peers,
            "lookup": self._lookup,
            "buckets": self._buckets,
            "publishrecord": self._publish_record,
            "localrecord": self._local_record,
            "findvalue": self._find_value,
            "lookupfault": self._lookup_fault,
            "poolcreate": self._diagnostic_pool_create,
            "poolinfo": self._diagnostic_pool_info,
            "sendtest": self._diagnostic_send_test,
            "messagecheck": self._diagnostic_message_check,
            "findvaluenocache": self._find_value_no_cache,
            "profiles": self._profiles,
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
        print("  connectroute <RouteJSON>")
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

        print('  sendfile <TunnelID> "path"')
        print('  sendfileto <NodeID> "path"')
        print('  sendfilealias <name> "path"')
        print("      Send file via established E2E; use C:/path on Windows")
        print("  files / transfers / filequota")
        print('  filetest <TunnelID> "path" [RequestID]')
        print("  filecheck <SenderID> <TransferID> [RequestID]")

        print("  history [NodeID]")
        print("      Show message history")

        print("  route <TunnelID>")
        print("      Show tunnel route")

        print("  health <TunnelID>")
        print("      Check tunnel availability")

        print("  peers")
        print("      Show known routing contacts")

        print("  lookup <NodeID> [RequestID]")
        print("      Perform DHT lookup with JSON trace")

        print("  buckets [RequestID]")
        print("      Export all routing buckets as JSON")

        print("  publishrecord [RequestID]")
        print("      Publish signed local NodeRecord")

        print("  localrecord <Key> [RequestID]")
        print("      Check local DHT storage")

        print("  findvalue <Key> [RequestID]")
        print("      Perform iterative DHT value lookup")

        print(
            "  lookupfault <TargetNodeID> "
            "<VictimNodeID> <RequestID>"
        )

        print(
            "      Perform synchronized lookup "
            "failure experiment"
        )

        print("  poolcreate <NodeID> [RequestID]")
        print("  poolinfo <NodeID> [RequestID]")
        print("  sendtest <TunnelID> <MessageID> [RequestID]")
        print("  messagecheck <SenderID> <MessageID> [RequestID]")

        print("  findvaluenocache <Key> [RequestID]")

        print("  profiles [RequestID]")
        print("      Export relay profiles and ratings as JSON")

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

    async def _connectroute(
            self,
            args: list[str],
    ) -> None:
        """Build a secure tunnel using explicit public contacts."""

        self._require_ake()

        if len(args) != 1:
            raise ValueError(
                "Usage: connectroute <RouteJSON>"
            )

        if self.node.tunnel_manager is None:
            raise ValueError(
                "Tunnel manager is unavailable"
            )

        path = Path(args[0])

        if not path.is_file():
            raise ValueError(
                "Route file does not exist"
            )

        if path.stat().st_size > 1024 * 1024:
            raise ValueError(
                "Route file is too large"
            )

        data = json.loads(
            path.read_text(
                encoding="utf-8-sig"
            )
        )

        if (
            not isinstance(data, dict)
            or data.get("schema_version") != 1
        ):
            raise ValueError(
                "Invalid route file schema"
            )

        raw_contacts = data.get("contacts")

        if not isinstance(raw_contacts, list):
            raise ValueError(
                "Contacts must be a list"
            )

        expected_count = (
            self.node.config.tunnel_relay_count + 2
        )

        if len(raw_contacts) != expected_count:
            raise ValueError(
                f"Expected {expected_count} contacts"
            )

        contacts = []

        for raw in raw_contacts:

            if (
                not isinstance(raw, dict)
                or set(raw) != {
                    "node_id",
                    "identity_algorithm",
                    "identity_public_key",
                    "host",
                    "port",
                }
            ):
                raise ValueError(
                    "Invalid contact fields"
                )

            if raw["identity_algorithm"] != "ed25519":
                raise ValueError(
                    "Ed25519 identity required"
                )

            if not all(
                isinstance(raw[field], str)
                for field in (
                    "node_id",
                    "identity_public_key",
                    "host",
                )
            ):
                raise ValueError(
                    "Invalid contact field types"
                )

            if type(raw["port"]) is not int:
                raise ValueError(
                    "Port must be an integer"
                )

            node_id = self._parse_hex_id(
                raw["node_id"],
                32,
                "NodeID",
            )

            public_key = self._parse_hex_id(
                raw["identity_public_key"],
                32,
                "Public key",
            )

            contact = Contact(
                node_id=node_id,
                identity_algorithm="ed25519",
                identity_public_key=public_key,
                host=raw["host"],
                port=raw["port"],
            )

            validate_contact(contact)

            contacts.append(contact)

        contacts = tuple(contacts)

        if contacts[0] != self.node.local_contact:
            raise ValueError(
                "Route source does not match local contact"
            )

        if len({
            contact.node_id
            for contact in contacts
        }) != len(contacts):
            raise ValueError(
                "Duplicate route participant"
            )

        if len({
            (contact.host, contact.port)
            for contact in contacts
        }) != len(contacts):
            raise ValueError(
                "Duplicate route endpoint"
            )

        route = TunnelRoute(
            source_node_id=contacts[0].node_id,

            relay_node_ids=tuple(
                contact.node_id
                for contact in contacts[1:-1]
            ),

            destination_node_id=contacts[-1].node_id,

            max_hops=(
                self.node.config.tunnel_max_hops
            ),
        )

        selected = SelectedRoute(
            route=route,
            contacts=contacts,
        )

        started = time.monotonic()

        print("Building fixed secure tunnel...")

        tunnel = (
            await self.node.tunnel_manager
            .build_selected_route(selected)
        )

        build_duration_ms = (
            time.monotonic() - started
        ) * 1000

        e2e_started = time.monotonic()

        try:

            print("Establishing E2E session...")

            await self.node.establish_tunnel_e2e(
                tunnel.tunnel_id
            )

            if not self.node.is_tunnel_e2e_established(
                tunnel.tunnel_id
            ):
                raise RuntimeError(
                    "E2E session was not established"
                )

        except BaseException:

            try:

                await self.node.close_tunnel(
                    tunnel.tunnel_id,
                    reason="fixed_route_e2e_failed",
                )

            except Exception:

                logger.warning(
                    "event=fixed_route_cleanup_failed "
                    "tunnel_id=%s",
                    tunnel.tunnel_id.hex(),
                )

            raise

        e2e_duration_ms = (
            time.monotonic() - e2e_started
        ) * 1000

        print()
        print("Fixed secure tunnel established")
        print("-" * 60)

        print(
            f"TunnelID: {tunnel.tunnel_id.hex()}"
        )

        print(
            f"Destination: "
            f"{selected.destination.node_id.hex()}"
        )

        print(
            f"Relays: {tunnel.route.relay_count}"
        )

        print(
            f"Hops: {tunnel.route.hop_count}"
        )

        print("State:", tunnel.state.value)

        print("E2E: established")

        print(
            f"Build duration: "
            f"{build_duration_ms:.3f} ms"
        )

        print(
            f"E2E duration: "
            f"{e2e_duration_ms:.3f} ms"
        )

        print()
        print("Route:")

        for index, contact in enumerate(contacts):

            if index == 0:
                role = "SOURCE"

            elif index == len(contacts) - 1:
                role = "DESTINATION"

            else:
                role = f"RELAY {index}"

            print(
                f"  {role}: "
                f"{contact.host}:{contact.port}"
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

    def _require_file_service(self) -> None:
        self._require_ake()
        if self.node.file_manager is None or self.node.file_storage is None:
            raise ValueError("File transfer service is disabled")

    @staticmethod
    def _print_file_result(result) -> None:
        print(json.dumps(result.to_dict(), ensure_ascii=True, indent=2))

    async def _sendfile(self, args: list[str]) -> None:
        self._require_file_service()
        if len(args) != 2:
            raise ValueError('Usage: sendfile <TunnelID> "path"')
        tunnel_id = self._parse_tunnel_id(args[0])
        result = await self.node.send_file(tunnel_id, Path(args[1]))
        self._print_file_result(result)

    async def _sendfileto(self, args: list[str]) -> None:
        self._require_file_service()
        if len(args) != 2:
            raise ValueError('Usage: sendfileto <NodeID> "path"')
        peer = self._parse_node_id(args[0])
        result = await self.node.send_file_to(peer, Path(args[1]))
        self._print_file_result(result)

    async def _sendfilealias(self, args: list[str]) -> None:
        self._require_file_service()
        if len(args) != 2:
            raise ValueError('Usage: sendfilealias <name> "path"')
        peer = await self._resolve_alias(args[0])
        if peer == self.node.identity.node_id:
            raise ValueError("Cannot send a file to local node")
        result = await self.node.send_file_to(peer, Path(args[1]))
        self._print_file_result(result)

    async def _files(self, args: list[str]) -> None:
        self._require_no_args(args)
        self._require_file_service()
        files = await asyncio.to_thread(self.node.get_received_files)
        print(json.dumps(files, ensure_ascii=True, indent=2))

    async def _transfers(self, args: list[str]) -> None:
        self._require_no_args(args)
        self._require_file_service()
        transfers = await asyncio.to_thread(self.node.get_file_transfers)
        print(json.dumps(transfers, ensure_ascii=True, indent=2))

    async def _filequota(self, args: list[str]) -> None:
        self._require_no_args(args)
        self._require_file_service()
        usage = await asyncio.to_thread(self.node.file_storage.storage_usage)
        print(json.dumps(usage, ensure_ascii=True, indent=2))

    async def _filetest(self, args: list[str]) -> None:
        if len(args) not in (2, 3):
            raise ValueError('Usage: filetest <TunnelID> "path" [RequestID]')
        request_id = self._diagnostic_request_id(args[2:])
        started = time.perf_counter()
        try:
            self._require_file_service()
            tunnel_id = self._parse_tunnel_id(args[0])
            result = await self.node.send_file(tunnel_id, Path(args[1]))
            data = result.to_dict()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            data = {
                "successful": False,
                "error_type": type(exc).__name__,
                "duration_ms": (time.perf_counter() - started) * 1000,
            }
        self._print_diagnostic("filetest", request_id, data)

    @staticmethod
    def _hash_received_file(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

    async def _filecheck(self, args: list[str]) -> None:
        if len(args) not in (2, 3):
            raise ValueError("Usage: filecheck <SenderID> <TransferID> [RequestID]")
        request_id = self._diagnostic_request_id(args[2:])
        data = {"successful": False, "found": False}
        try:
            self._require_file_service()
            sender = self._parse_node_id(args[0]).hex()
            transfer_id = self._parse_hex_id(args[1], 16, "TransferID").hex()
            data.update(sender_node_id=sender, transfer_id=transfer_id)
            files = await asyncio.to_thread(self.node.get_received_files)
            matches = [item for item in files if item["sender_node_id"] == sender
                       and item["transfer_id"] == transfer_id]
            if len(matches) == 1:
                item = matches[0]
                digest = await asyncio.to_thread(self._hash_received_file, Path(item["path"]))
                data.update(found=True, successful=True, sha256=digest,
                            file_size=item["file_size"], filename=item["filename"])
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            data["error_type"] = type(exc).__name__
        self._print_diagnostic("filecheck", request_id, data)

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


    @staticmethod
    def _diagnostic_request_id(
            args: list[str],
    ) -> str:

        if not args:
            return "manual"

        if len(args) != 1:
            raise ValueError(
                "Invalid diagnostic request arguments"
            )

        request_id = args[0]

        if not re.fullmatch(
            r"[A-Za-z0-9_-]{1,64}",
            request_id,
        ):
            raise ValueError(
                "Invalid diagnostic RequestID"
            )

        return request_id

    @staticmethod
    def _print_diagnostic(
            command: str,
            request_id: str,
            data: dict,
    ) -> None:
        """Выводит машиночитаемый результат."""

        result = {
            "schema_version": 1,
            "command": command,
            "request_id": request_id,
            **data,
        }

        print(
            "\nDIAGNOSTIC_JSON "
            + json.dumps(
                result,
                ensure_ascii=True,
                separators=(",", ":"),
                allow_nan=False,
            ),
            flush=True,
        )

    @staticmethod
    def _contact_to_json(contact) -> dict:

        return {
            "node_id": contact.node_id.hex(),
            "host": contact.host,
            "port": contact.port,
            "identity_algorithm": (
                contact.identity_algorithm
            ),
        }

    def _routing_snapshot(self) -> dict:
        """Формирует снимок локальной routing table."""

        table = self.node.routing_table

        buckets = []
        contact_ids = []

        for index, bucket in enumerate(
                table.buckets
        ):

            contacts = [
                self._contact_to_json(contact)
                for contact in bucket.contacts
            ]

            contact_ids.extend(
                contact["node_id"]
                for contact in contacts
            )

            buckets.append({
                "index": index,
                "capacity": bucket.capacity,
                "size": len(contacts),
                "contacts": contacts,
            })

        unique_ids = set(contact_ids)

        return {
            "node_id": (
                self.node.identity.node_id.hex()
            ),

            "timestamp_ns": time.time_ns(),

            "monotonic_ns": time.monotonic_ns(),

            "transport_mode": (
                self.node.config.transport_mode
            ),

            "k": table.k_bucket_size,

            "alpha": self.node.config.alpha,

            "bucket_count": len(buckets),

            "nonempty_buckets": sum(
                1
                for bucket in buckets
                if bucket["size"] > 0
            ),

            "total_contacts": len(contact_ids),

            "unique_contacts": len(unique_ids),

            "duplicate_contacts": (
                len(contact_ids) - len(unique_ids)
            ),

            "contains_local_node": (
                self.node.identity.node_id.hex()
                in unique_ids
            ),

            "contact_ids": sorted(unique_ids),

            "buckets": buckets,
        }

    async def _buckets(
            self,
            args: list[str],
    ) -> None:
        """Экспортирует все k-bucket узла."""

        request_id = (
            self._diagnostic_request_id(args)
        )

        snapshot = self._routing_snapshot()

        self._print_diagnostic(
            command="buckets",
            request_id=request_id,
            data={
                "ok": True,
                **snapshot,
            },
        )

    async def _lookup(
            self,
            args: list[str],
    ) -> None:
        """Выполняет реальный DHT lookup."""

        self._require_ake()

        if not 1 <= len(args) <= 2:

            raise ValueError(
                "Usage: lookup "
                "<NodeID> [RequestID]"
            )

        target_node_id = self._parse_node_id(
            args[0]
        )

        request_id = (
            self._diagnostic_request_id(
                args[1:]
            )
        )

        local_node_id = (
            self.node.identity.node_id
        )

        table = self.node.routing_table

        # Состояние фиксируется непосредственно
        # перед началом реального поиска.

        before = self._routing_snapshot()

        target_known_before = (
            table.get_contact(
                target_node_id
            ) is not None
        )

        initial_contacts = table.closest(
            target_node_id,
            limit=self.node.config.k_bucket_size,
        )

        initial_contact_ids = [
            contact.node_id.hex()
            for contact in initial_contacts
        ]

        started_ns = time.monotonic_ns()

        try:

            result = await self.node.lookup_node(
                target_node_id,
                collect_trace=True,
            )

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            self._print_diagnostic(
                command="lookup",
                request_id=request_id,
                data={
                    "ok": False,

                    "initiator_node_id": (
                        local_node_id.hex()
                    ),

                    "target_node_id": (
                        target_node_id.hex()
                    ),

                    "target_known_before": (
                        target_known_before
                    ),

                    "initial_contact_ids": (
                        initial_contact_ids
                    ),

                    "routing_size_before": (
                        before["total_contacts"]
                    ),

                    "found": False,

                    "error_type": (
                        type(exc).__name__
                    ),

                    "error": str(exc),

                    "started_monotonic_ns": (
                        started_ns
                    ),

                    "finished_monotonic_ns": (
                        time.monotonic_ns()
                    ),
                },
            )

            return

        finished_ns = time.monotonic_ns()

        trace = [
            asdict(event)
            for event in (result.trace or [])
        ]

        target_hex = target_node_id.hex()
        local_hex = local_node_id.hex()

        # Промежуточный узел — участник,
        # который не является инициатором
        # или искомым узлом и успешно
        # обработал FIND_NODE.

        intermediate_nodes = sorted({
            event["peer_node_id"]

            for event in trace

            if (
                event["status"] == "success"

                and event["peer_node_id"]
                not in (
                    local_hex,
                    target_hex,
                )
            )
        })

        # Отдельно фиксируем узлы,
        # которые вернули искомый контакт.

        target_discovered_via = sorted({
            event["peer_node_id"]

            for event in trace

            if (
                event["status"] == "success"

                and event["peer_node_id"]
                not in (
                    local_hex,
                    target_hex,
                )

                and target_hex
                in event["returned_contacts"]
            )
        })

        after = self._routing_snapshot()

        multihop_confirmed = (
            result.found

            and not target_known_before

            and bool(intermediate_nodes)

            and bool(target_discovered_via)
        )

        self._print_diagnostic(
            command="lookup",
            request_id=request_id,

            data={
                "ok": True,

                "initiator_node_id": local_hex,

                "target_node_id": target_hex,

                "target_known_before": (
                    target_known_before
                ),

                "target_known_after": (
                    table.get_contact(
                        target_node_id
                    ) is not None
                ),

                "routing_size_before": (
                    before["total_contacts"]
                ),

                "routing_size_after": (
                    after["total_contacts"]
                ),

                "initial_contact_ids": (
                    initial_contact_ids
                ),

                "found": result.found,

                "rpc_count": result.rpc_count,

                "iterations": result.iterations,

                "timeouts": result.timeouts,

                "duration_ms": (
                    result.duration_ms
                ),

                "verification_count": (
                    result.verification_count
                ),

                "verification_failures": (
                    result.verification_failures
                ),

                "verification_duration_ms": (
                    result.verification_duration_ms
                ),

                "failed_contacts": list(
                    result.failed_contacts or []
                ),

                "closest_contacts": [
                    self._contact_to_json(contact)

                    for contact
                    in result.closest_contacts
                ],

                "intermediate_nodes": (
                    intermediate_nodes
                ),

                "intermediate_count": (
                    len(intermediate_nodes)
                ),

                "target_discovered_via": (
                    target_discovered_via
                ),

                "multihop_confirmed": (
                    multihop_confirmed
                ),

                "started_monotonic_ns": (
                    started_ns
                ),

                "finished_monotonic_ns": (
                    finished_ns
                ),

                "trace": trace,
            },
        )



    async def _publish_record(
        self,
        args: list[str],
    ) -> None:
        """Публикует подписанную запись узла."""

        self._require_ake()

        request_id = (
            self._diagnostic_request_id(args)
        )

        started_ns = time.monotonic_ns()

        try:

            config = self.node.config

            address = (
                f"{config.listen_host}:"
                f"{config.listen_port}"
            )

            record = create_node_record(
                identity=self.node.identity,

                addresses=[address],

                sequence_number=time.time_ns(),

                ttl_seconds=MAX_TTL_SECONDS,
            )

            validate_node_record(record)

            result = await self.node.publish_record(
                record
            )

            data = {
                "ok": True,

                "node_id": record.node_id.hex(),

                "key": result.key.hex(),

                "addresses": list(
                    record.addresses
                ),

                "sequence_number": (
                    record.sequence_number
                ),

                "issued_at": record.issued_at,

                "expires_at": record.expires_at,

                "ttl_seconds": (
                    record.expires_at
                    - record.issued_at
                ),

                "signature_valid": True,

                "attempted": result.attempted,

                "confirmed": result.confirmed,

                "required": result.required,

                "successful": result.successful,

                "fully_replicated": (
                    result.fully_replicated
                ),

                "confirmed_nodes": [
                    node_id.hex()

                    for node_id
                    in result.confirmed_nodes
                ],

                "failed_nodes": [
                    node_id.hex()

                    for node_id
                    in result.failed_nodes
                ],
            }

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            data = {
                "ok": False,

                "node_id": (
                    self.node.identity.node_id.hex()
                ),

                "error_type": type(exc).__name__,

                "error": str(exc),
            }

        data["duration_ms"] = (
            time.monotonic_ns() - started_ns
        ) / 1_000_000

        self._print_diagnostic(
            command="publishrecord",

            request_id=request_id,

            data=data,
        )


    async def _local_record(
        self,
        args: list[str],
    ) -> None:
        """Проверяет наличие записи без сетевого поиска."""

        self._require_ake()

        if not 1 <= len(args) <= 2:

            raise ValueError(
                "Usage: localrecord "
                "<Key> [RequestID]"
            )

        key = self._parse_hex_id(
            args[0],

            32,

            "DHT key",
        )

        request_id = (
            self._diagnostic_request_id(
                args[1:]
            )
        )

        try:

            record = await self.node.dht_storage.get(
                key
            )

            if record is not None:

                validate_node_record(record)

                if node_record_key(
                    record.node_id
                ) != key:

                    raise ValueError(
                        "Local record key mismatch"
                    )

            data = {
                "ok": True,

                "node_id": (
                    self.node.identity.node_id.hex()
                ),

                "key": key.hex(),

                "present": record is not None,

                "owner_node_id": (
                    record.node_id.hex()
                    if record is not None
                    else None
                ),

                "sequence_number": (
                    record.sequence_number
                    if record is not None
                    else None
                ),
            }

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            data = {
                "ok": False,

                "node_id": (
                    self.node.identity.node_id.hex()
                ),

                "key": key.hex(),

                "error_type": type(exc).__name__,

                "error": str(exc),
            }

        self._print_diagnostic(
            command="localrecord",

            request_id=request_id,

            data=data,
        )

    async def _find_value(
            self,
            args: list[str],
            *,
            cache_result: bool = True,
    ) -> None:

        self._require_ake()

        if not 1 <= len(args) <= 2:

            raise ValueError(
                "Usage: findvalue "
                "<Key> [RequestID]"
            )

        key = self._parse_hex_id(
            args[0],

            32,

            "DHT key",
        )

        request_id = (
            self._diagnostic_request_id(
                args[1:]
            )
        )

        started_ns = time.monotonic_ns()

        data = {
            "node_id": (
                self.node.identity.node_id.hex()
            ),
            "key": key.hex(),
            "cache_result": cache_result,
            "local_record_before": None,
            "found": False,
            "signature_valid": False,
            "network_lookup_confirmed": False,
        }

        try:

            local_record = (
                await self.node.dht_storage.get(
                    key
                )
            )

            data["local_record_before"] = (
                local_record is not None
            )

            record = await self.node.lookup_value(
                key,
                cache_result=cache_result,
            )

            if record is not None:

                validate_node_record(record)

                if node_record_key(
                    record.node_id
                ) != key:

                    raise ValueError(
                        "FIND_VALUE record key mismatch"
                    )

                data.update({
                    "found": True,

                    "signature_valid": True,

                    "owner_node_id": (
                        record.node_id.hex()
                    ),

                    "addresses": list(
                        record.addresses
                    ),

                    "sequence_number": (
                        record.sequence_number
                    ),

                    "issued_at": record.issued_at,

                    "expires_at": record.expires_at,

                    "network_lookup_confirmed": (
                        local_record is None
                    ),
                })

            local_after = (
                await self.node.dht_storage.get(
                    key
                )
            )

            data["local_record_after"] = (
                local_after is not None
            )

            data["ok"] = True

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            data.update({
                "ok": False,

                "error_type": type(exc).__name__,

                "error": str(exc),
            })

        finished_ns = time.monotonic_ns()

        data.update({
            "started_monotonic_ns": started_ns,

            "finished_monotonic_ns": finished_ns,

            "duration_ms": (
                finished_ns - started_ns
            ) / 1_000_000,
        })

        self._print_diagnostic(
            command=(
                "findvalue"
                if cache_result
                else "findvaluenocache"
            ),
            request_id=request_id,
            data=data,
        )


    async def _lookup_fault(
        self,
        args: list[str],
    ) -> None:
        """Выполняет lookup с управляемым отказом."""

        self._require_ake()

        if len(args) != 3:

            raise ValueError(
                "Usage: lookupfault "
                "<TargetNodeID> "
                "<VictimNodeID> "
                "<RequestID>"
            )

        target_id = self._parse_node_id(
            args[0]
        )

        victim_id = self._parse_node_id(
            args[1]
        )

        request_id = (
            self._diagnostic_request_id(
                args[2:]
            )
        )

        local_id = self.node.identity.node_id

        if len({
            local_id,
            target_id,
            victim_id,
        }) != 3:

            raise ValueError(
                "Source, target and victim "
                "must be different nodes"
            )

        fault_dir = (
            Path(self.node.config.node_state_dir)

            / "experiment_control"

            / request_id
        )

        fault_dir.mkdir(
            parents=True,
            exist_ok=False,
        )

        ready_path = (
            fault_dir
            / "lookup_fault_ready.json"
        )

        release_path = (
            fault_dir
            / "lookup_fault_release.json"
        )

        table = self.node.routing_table

        target_known_before = (
            table.get_contact(target_id)
            is not None
        )

        initial_contacts = table.closest(
            target_id,

            limit=self.node.config.k_bucket_size,
        )

        initial_ids = [
            contact.node_id

            for contact in initial_contacts
        ]

        first_batch = initial_ids[
            :self.node.config.alpha
        ]

        started_ns = time.monotonic_ns()

        fault_triggered = False

        fault_ready_ns = None

        fault_released_ns = None

        victim_ping_ok = False

        data = {
            "initiator_node_id": local_id.hex(),

            "target_node_id": target_id.hex(),

            "victim_node_id": victim_id.hex(),

            "target_known_before": (
                target_known_before
            ),

            "initial_contact_ids": [
                item.hex()
                for item in initial_ids
            ],

            "first_batch_ids": [
                item.hex()
                for item in first_batch
            ],

            "found": False,
        }

        def write_control(
            path: Path,
            payload: dict,
        ) -> None:

            temporary = path.with_suffix(
                ".tmp"
            )

            temporary.write_text(
                json.dumps(payload),

                encoding="utf-8",
            )

            temporary.replace(path)

        async def before_query(
            contact,

            target: bytes,
        ) -> None:

            nonlocal fault_triggered

            nonlocal fault_ready_ns

            nonlocal fault_released_ns

            nonlocal victim_ping_ok

            if (
                contact.node_id != victim_id

                or target != target_id

                or fault_triggered
            ):

                return

            # Проверяем, что кандидат
            # действительно доступен перед отказом.

            await self.node.ping(
                host=contact.host,

                port=contact.port,

                expected_node_id=victim_id,

                update_routing=False,
            )

            victim_ping_ok = True

            fault_triggered = True

            fault_ready_ns = time.monotonic_ns()

            write_control(
                ready_path,

                {
                    "request_id": request_id,

                    "initiator_node_id": (
                        local_id.hex()
                    ),

                    "target_node_id": (
                        target_id.hex()
                    ),

                    "victim_node_id": (
                        victim_id.hex()
                    ),

                    "lookup_started_monotonic_ns": (
                        started_ns
                    ),

                    "ready_monotonic_ns": (
                        fault_ready_ns
                    ),

                    "victim_ping_ok": True,
                },
            )

            # Ожидаем фактического завершения
            # процесса кандидата.

            deadline = (
                time.monotonic() + 15.0
            )

            while not release_path.exists():

                if time.monotonic() >= deadline:

                    raise TimeoutError(
                        "Lookup fault release timeout"
                    )

                await asyncio.sleep(0.02)

            release = json.loads(
                release_path.read_text(
                    encoding="utf-8"
                )
            )

            if (
                release.get("request_id")
                != request_id

                or release.get("victim_node_id")
                != victim_id.hex()

                or release.get("victim_stopped")
                is not True
            ):

                raise RuntimeError(
                    "Invalid lookup fault release"
                )

            fault_released_ns = (
                time.monotonic_ns()
            )

            # После выхода из callback
            # выполняется настоящий FIND_NODE
            # к уже отключённому кандидату.

        try:

            if target_known_before:

                raise RuntimeError(
                    "Target is already known"
                )

            if victim_id not in first_batch:

                raise RuntimeError(
                    "Victim is not in first lookup batch"
                )

            result = await self.node.lookup_node(
                target_id,

                collect_trace=True,

                before_query=before_query,
            )

            trace = [
                asdict(event)

                for event
                in (result.trace or [])
            ]

            victim_failures = [
                event

                for event in trace

                if (
                    event["peer_node_id"]
                    == victim_id.hex()

                    and event["status"] in (
                        "error",

                        "timeout_or_connection_error",
                    )
                )
            ]

            intermediate_nodes = sorted({
                event["peer_node_id"]

                for event in trace

                if (
                    event["status"] == "success"

                    and event["peer_node_id"]
                    not in (
                        local_id.hex(),

                        target_id.hex(),

                        victim_id.hex(),
                    )
                )
            })

            discovered_via = sorted({
                event["peer_node_id"]

                for event in trace

                if (
                    event["status"] == "success"

                    and event["peer_node_id"]
                    not in (
                        local_id.hex(),

                        target_id.hex(),

                        victim_id.hex(),
                    )

                    and target_id.hex()
                    in event["returned_contacts"]
                )
            })

            data.update({
                "ok": True,

                "found": result.found,

                "rpc_count": result.rpc_count,

                "iterations": result.iterations,

                "timeouts": result.timeouts,

                "duration_ms": (
                    result.duration_ms
                ),

                "verification_count": (
                    result.verification_count
                ),

                "verification_failures": (
                    result.verification_failures
                ),

                "victim_failure_observed": (
                    bool(victim_failures)
                ),

                "victim_failure_events": (
                    victim_failures
                ),

                "intermediate_nodes": (
                    intermediate_nodes
                ),

                "target_discovered_via": (
                    discovered_via
                ),

                "closest_contacts": [
                    self._contact_to_json(contact)

                    for contact
                    in result.closest_contacts
                ],

                "trace": trace,
            })

        except asyncio.CancelledError:

            raise

        except Exception as exc:

            data.update({
                "ok": False,

                "error_type": (
                    type(exc).__name__
                ),

                "error": str(exc),
            })

        data.update({
            "fault_triggered": (
                fault_triggered
            ),

            "victim_ping_ok": (
                victim_ping_ok
            ),

            "started_monotonic_ns": (
                started_ns
            ),

            "fault_ready_monotonic_ns": (
                fault_ready_ns
            ),

            "fault_released_monotonic_ns": (
                fault_released_ns
            ),

            "finished_monotonic_ns": (
                time.monotonic_ns()
            ),
        })

        data["passed"] = (
            data.get("ok") is True

            and data.get("found") is True

            and not target_known_before

            and fault_triggered

            and victim_ping_ok

            and fault_released_ns is not None

            and data.get(
                "victim_failure_observed"
            ) is True

            and bool(
                data.get("target_discovered_via")
            )
        )

        self._print_diagnostic(
            command="lookupfault",

            request_id=request_id,

            data=data,
        )


    async def _diagnostic_pool_create(
        self,
        args: list[str],
    ) -> None:
        """Регистрирует пул для эксперимента."""

        self._require_ake()

        if not 1 <= len(args) <= 2:
            raise ValueError(
                "Usage: poolcreate "
                "<NodeID> [RequestID]"
            )

        destination = self._parse_node_id(
            args[0]
        )

        request_id = (
            self._diagnostic_request_id(
                args[1:]
            )
        )

        data = {
            "node_id": (
                self.node.identity.node_id.hex()
            ),

            "destination_node_id": (
                destination.hex()
            ),
        }

        try:

            created = (
                self.node.register_tunnel_pool(
                    destination
                )
            )

            data.update({
                "ok": True,

                "created": created,

                "registered": (
                    self.node.tunnel_pool
                    .is_registered(destination)
                ),

                "target_size": (
                    self.node.tunnel_pool
                    .target_size
                ),

                "automatic_maintenance": True,
            })

        except Exception as exc:

            data.update({
                "ok": False,

                "error_type": type(exc).__name__,

                "error": str(exc),
            })

        self._print_diagnostic(
            command="poolcreate",

            request_id=request_id,

            data=data,
        )


    async def _diagnostic_pool_info(
        self,
        args: list[str],
    ) -> None:
        """Возвращает рабочие туннели и маршруты."""

        self._require_ake()

        if not 1 <= len(args) <= 2:
            raise ValueError(
                "Usage: poolinfo "
                "<NodeID> [RequestID]"
            )

        destination = self._parse_node_id(
            args[0]
        )

        request_id = (
            self._diagnostic_request_id(
                args[1:]
            )
        )

        data = {
            "node_id": (
                self.node.identity.node_id.hex()
            ),

            "destination_node_id": (
                destination.hex()
            ),
        }

        try:

            pool = self.node.tunnel_pool

            if pool is None:

                raise RuntimeError(
                    "Tunnel pool is unavailable"
                )

            status = (
                self.node.get_tunnel_pool_status(
                    destination
                )
            )

            entries = pool.get_active_entries(
                destination
            )

            tunnels = []

            for entry in entries:

                tunnel = entry.tunnel

                route = tunnel.route

                tunnel_id = entry.tunnel_id

                tunnels.append({
                    "tunnel_id": tunnel_id.hex(),

                    "source_node_id": (
                        route.source_node_id.hex()
                    ),

                    "destination_node_id": (
                        route.destination_node_id.hex()
                    ),

                    "relay_node_ids": [
                        node_id.hex()

                        for node_id
                        in route.relay_node_ids
                    ],

                    "route": [
                        node_id.hex()

                        for node_id
                        in route.nodes
                    ],

                    "relay_count": (
                        route.relay_count
                    ),

                    "hop_count": (
                        route.hop_count
                    ),

                    "state": entry.state.value,

                    "active": entry.is_active,

                    "remaining_ttl": (
                        entry.remaining_ttl()
                    ),

                    "e2e_established": (
                        self.node
                        .is_tunnel_e2e_established(
                            tunnel_id
                        )
                    ),
                })

            data.update({
                "ok": True,

                "registered": (
                    pool.is_registered(
                        destination
                    )
                ),

                "target_size": status.target_size,

                "active_count": status.active_count,

                "missing_count": (
                    status.missing_count
                ),

                "is_ready": status.is_ready,

                "is_available": (
                    status.is_available
                ),

                "refilling": (
                    self.node.is_tunnel_pool_refilling(
                        destination
                    )
                ),

                "primary_tunnel_id": (
                    status.primary_tunnel_id.hex()

                    if status.primary_tunnel_id
                    is not None

                    else None
                ),

                "active_tunnel_ids": [
                    tunnel_id.hex()

                    for tunnel_id
                    in status.active_tunnel_ids
                ],

                "tunnels": tunnels,
            })

        except Exception as exc:

            data.update({
                "ok": False,

                "error_type": (
                    type(exc).__name__
                ),

                "error": str(exc),
            })

        data["monotonic_ns"] = (
            time.monotonic_ns()
        )

        self._print_diagnostic(
            command="poolinfo",

            request_id=request_id,

            data=data,
        )


    async def _diagnostic_send_test(
        self,
        args: list[str],
    ) -> None:
        """Отправляет синтетическое тестовое сообщение."""

        self._require_ake()

        if not 2 <= len(args) <= 3:

            raise ValueError(
                "Usage: sendtest "
                "<TunnelID> <MessageID> "
                "[RequestID]"
            )

        tunnel_id = self._parse_tunnel_id(
            args[0]
        )

        message_id = self._parse_hex_id(
            args[1],

            16,

            "MessageID",
        )

        request_id = (
            self._diagnostic_request_id(
                args[2:]
            )
        )

        # Используем только синтетические данные,
        # а не реальные пользовательские сообщения.

        content = (
            b"SPRINT6_RELAY_FAILURE:"
            + message_id.hex().encode("ascii")
        )

        started_ns = time.monotonic_ns()

        data = {
            "node_id": (
                self.node.identity.node_id.hex()
            ),

            "requested_tunnel_id": (
                tunnel_id.hex()
            ),

            "message_id": message_id.hex(),

            "content_sha256": (
                hashlib.sha256(content)
                .hexdigest()
            ),

            "content_size": len(content),

            "acknowledged": False,
        }

        try:

            ack = await self.node.send_app_message(
                tunnel_id,

                content,

                message_id=message_id,
            )

            acknowledged = (
                ack["message_id"] == message_id

                and ack["recipient_node_id"]
                == self.node.identity.node_id
            )

            data.update({
                "ok": acknowledged,

                "acknowledged": acknowledged,

                "ack_message_id": (
                    ack["message_id"].hex()
                ),

                "ack_sender_node_id": (
                    ack["sender_node_id"].hex()
                ),

                "ack_recipient_node_id": (
                    ack["recipient_node_id"].hex()
                ),
            })

        except asyncio.CancelledError:

            raise

        except Exception as exc:

            data.update({
                "ok": False,

                "error_type": type(exc).__name__,

                "error": str(exc),
            })

        finished_ns = time.monotonic_ns()

        data.update({
            "started_monotonic_ns": (
                started_ns
            ),

            "finished_monotonic_ns": (
                finished_ns
            ),

            "duration_ms": (
                finished_ns - started_ns
            ) / 1_000_000,
        })

        self._print_diagnostic(
            command="sendtest",

            request_id=request_id,

            data=data,
        )


    async def _diagnostic_message_check(
        self,
        args: list[str],
    ) -> None:
        """Проверяет получение контрольного сообщения."""

        self._require_ake()

        if not 2 <= len(args) <= 3:

            raise ValueError(
                "Usage: messagecheck "
                "<SenderID> <MessageID> "
                "[RequestID]"
            )

        sender_id = self._parse_node_id(
            args[0]
        )

        message_id = self._parse_hex_id(
            args[1],

            16,

            "MessageID",
        )

        request_id = (
            self._diagnostic_request_id(
                args[2:]
            )
        )

        expected_content = (
            b"SPRINT6_RELAY_FAILURE:"
            + message_id.hex().encode("ascii")
        )

        data = {
            "node_id": (
                self.node.identity.node_id.hex()
            ),

            "sender_node_id": sender_id.hex(),

            "message_id": message_id.hex(),

            "present": False,

            "content_matches": False,
        }

        try:

            manager = self.node.app_manager

            if (
                manager is None

                or manager.message_storage
                is None
            ):

                raise RuntimeError(
                    "Application storage unavailable"
                )

            record = manager.message_storage.get(
                sender_id,

                message_id,
            )

            if record is not None:

                incoming = (
                    record.direction
                    == MessageDirection.INCOMING
                )

                content_matches = (
                    record.content
                    == expected_content
                )

                data.update({
                    "present": True,

                    "incoming": incoming,

                    "recipient_node_id": (
                        record.recipient_node_id.hex()
                    ),

                    "content_matches": (
                        content_matches
                    ),

                    "content_sha256": (
                        hashlib.sha256(
                            record.content
                        ).hexdigest()
                    ),

                    "content_size": (
                        len(record.content)
                    ),

                    "delivered": (
                        incoming

                        and content_matches

                        and record.recipient_node_id
                        == self.node.identity.node_id
                    ),
                })

            data["ok"] = True

        except Exception as exc:

            data.update({
                "ok": False,

                "error_type": type(exc).__name__,

                "error": str(exc),
            })

        data["monotonic_ns"] = (
            time.monotonic_ns()
        )

        self._print_diagnostic(
            command="messagecheck",

            request_id=request_id,

            data=data,
        )

    async def _find_value_no_cache(
        self,
        args: list[str],
    ) -> None:
        """Диагностический FIND_VALUE без кеширования."""

        await self._find_value(
            args,
            cache_result=False,
        )

    async def _profiles(
        self,
        args: list[str],
    ) -> None:
        """Export local relay performance profiles."""

        self._require_ake()

        request_id = self._diagnostic_request_id(
            args
        )

        profiles = self.node.get_relay_profiles()

        config = self.node.config

        self._print_diagnostic(
            command="profiles",

            request_id=request_id,

            data={
                "ok": True,

                "node_id": (
                    self.node.identity.node_id.hex()
                ),

                "strategy": (
                    self.node.route_selector.strategy
                ),

                "ema_alpha": (
                    config.relay_profile_ema_alpha
                ),

                "max_profiles": (
                    config.relay_profile_max_entries
                ),

                "ttl_seconds": (
                    config.relay_profile_ttl_seconds
                ),

                "timestamp_ns": time.time_ns(),

                "monotonic_ns": time.monotonic_ns(),

                "profile_count": len(profiles),

                "profiles": profiles,
            },
        )




