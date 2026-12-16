from __future__ import annotations

import asyncio
import logging
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from p2p.protocol.contact import Contact, validate_contact
from p2p.protocol.payload_codec import PayloadError
from p2p.routing.lookup import LookupResult
from p2p.transport.connection import RpcError
from p2p.tunnel.relay_profiles import RelayProfileStore
from p2p.tunnel.relay_rating import calculate_relay_rating
from p2p.tunnel.models import (
    DEFAULT_MAX_HOPS,
    MIN_RELAY_COUNT,
    TunnelRoute,
    validate_node_id,
)

from p2p.tunnel.relay_diversity import (
    validate_diversity_mode,
    order_diverse_candidates,
    describe_route_diversity,
)

logger = logging.getLogger(__name__)


LookupCallback = Callable[
    [bytes],
    Awaitable[LookupResult],
]

PingCallback = Callable[
    [Contact],
    Awaitable[bool],
]


class RouteSelectionError(RuntimeError):
    """Ошибка выбора маршрута туннеля."""


@dataclass(frozen=True, slots=True)
class SelectedRoute:
    """Маршрут и контакты всех его участников."""

    route: TunnelRoute
    contacts: tuple[Contact, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "contacts",
            tuple(self.contacts),
        )

        for contact in self.contacts:
            validate_contact(contact)

        contact_ids = tuple(
            contact.node_id
            for contact in self.contacts
        )

        if contact_ids != self.route.nodes:
            raise RouteSelectionError(
                "Contacts do not match tunnel route"
            )

    @property
    def source(self) -> Contact:
        return self.contacts[0]

    @property
    def destination(self) -> Contact:
        return self.contacts[-1]

    @property
    def relays(self) -> tuple[Contact, ...]:
        return self.contacts[1:-1]

    @property
    def first_hop(self) -> Contact:
        return self.contacts[1]

    def get_contact(self, node_id: bytes) -> Contact:
        for contact in self.contacts:
            if contact.node_id == node_id:
                return contact

        raise RouteSelectionError(
            "Node is not part of selected route"
        )


class RouteSelector:
    """Выбирает доступные ретрансляторы через DHT."""

    def __init__(
        self,
        *,
        local_contact: Contact,
        lookup: LookupCallback,
        ping: PingCallback,
        relay_count: int = MIN_RELAY_COUNT,
        max_hops: int = DEFAULT_MAX_HOPS,
        alpha: int = 3,
        discovery_attempts: int = 4,
        selection_timeout: float = 15.0,
        strategy: str = "random",
        relay_profiles: RelayProfileStore | None = None,
        diversity_mode: str = "off",
    ) -> None:
        validate_contact(local_contact)
        validate_node_id(local_contact.node_id)

        if (
            type(relay_count) is not int
            or relay_count < MIN_RELAY_COUNT
        ):
            raise ValueError(
                "At least 3 relays are required"
            )

        if (
            type(max_hops) is not int
            or not relay_count + 1 <= max_hops <= 255
        ):
            raise ValueError("Invalid max_hops")

        if type(alpha) is not int or alpha <= 0:
            raise ValueError("Invalid alpha")

        if (
            type(discovery_attempts) is not int
            or discovery_attempts <= 0
        ):
            raise ValueError(
                "Invalid discovery_attempts"
            )

        if selection_timeout <= 0:
            raise ValueError(
                "Invalid selection_timeout"
            )

        if type(strategy) is not str or strategy not in ("random", "rated"):
            raise ValueError("Invalid relay selection strategy")

        if strategy == "rated" and not isinstance(relay_profiles, RelayProfileStore):
            raise ValueError("Rated selection requires relay profiles")

        self.strategy = strategy
        self.relay_profiles = relay_profiles
        validate_diversity_mode(diversity_mode)

        self.diversity_mode = diversity_mode

        self.local_contact = local_contact
        self.lookup = lookup
        self.ping = ping

        self.relay_count = relay_count
        self.max_hops = max_hops
        self.alpha = alpha
        self.discovery_attempts = discovery_attempts
        self.selection_timeout = selection_timeout

        self._random = secrets.SystemRandom()

    async def _check_contact(
        self,
        contact: Contact,
    ) -> bool:
        try:
            validate_contact(contact)

            if contact.identity_algorithm != "ed25519":
                return False

            available = await self.ping(contact)

        except asyncio.CancelledError:
            raise

        except (
            OSError,
            RpcError,
            PayloadError,
            ValueError,
            TimeoutError,
        ):
            available = False

        logger.info(
            "event=tunnel_candidate_checked "
            "node_id=%s available=%s",
            contact.node_id.hex(),
            available is True,
        )

        return available is True

    async def _discover_candidates(
        self,
        destination_node_id: bytes,
        excluded_node_ids: set[bytes],
    ) -> tuple[Contact, dict[bytes, Contact]]:

        destination: Contact | None = None
        candidates: dict[bytes, Contact] = {}

        targets = [
            destination_node_id,
            self.local_contact.node_id,
        ]

        targets.extend(
            secrets.token_bytes(32)
            for _ in range(self.discovery_attempts)
        )

        for target in targets:
            try:
                result = await self.lookup(target)

            except asyncio.CancelledError:
                raise

            except (
                OSError,
                RpcError,
                PayloadError,
                TimeoutError,
            ):
                logger.warning(
                    "event=tunnel_discovery_failed "
                    "target=%s",
                    target.hex(),
                )
                continue

            for contact in result.closest_contacts:
                try:
                    validate_contact(contact)
                    validate_node_id(contact.node_id)

                except (PayloadError, ValueError):
                    continue

                if contact.identity_algorithm != "ed25519":
                    continue

                node_id = contact.node_id

                if node_id == destination_node_id:
                    destination = contact
                    continue

                if node_id == self.local_contact.node_id:
                    continue

                if node_id in excluded_node_ids:
                    continue

                candidates.setdefault(
                    node_id,
                    contact,
                )

            logger.info(
                "event=tunnel_discovery_completed "
                "target=%s candidates=%d "
                "rpc_count=%d iterations=%d",
                target.hex(),
                len(candidates),
                result.rpc_count,
                result.iterations,
            )

        if destination is None:
            raise RouteSelectionError(
                "Destination was not found in DHT"
            )

        return destination, candidates

    async def _select(
        self,
        destination_node_id: bytes,
        excluded_node_ids: set[bytes],
    ) -> SelectedRoute:

        destination, candidates = (
            await self._discover_candidates(
                destination_node_id,
                excluded_node_ids,
            )
        )

        if not await self._check_contact(destination):
            raise RouteSelectionError(
                "Destination is unavailable"
            )

        semaphore = asyncio.Semaphore(self.alpha)

        async def verify(
            contact: Contact,
        ) -> Contact | None:
            async with semaphore:
                if await self._check_contact(contact):
                    return contact

                return None

        checked = await asyncio.gather(
            *(
                verify(contact)
                for contact in candidates.values()
            )
        )

        available = [
            contact
            for contact in checked
            if contact is not None
        ]

        # Не допускаем использования одного
        # сетевого адреса несколькими участниками.
        used_endpoints = {
            (
                self.local_contact.host,
                self.local_contact.port,
            ),
            (
                destination.host,
                destination.port,
            ),
        }

        # Shuffle first so ties retain a random order.
        self._random.shuffle(available)

        if self.strategy == "rated":
            assert self.relay_profiles is not None
            available.sort(
                key=lambda contact: calculate_relay_rating(
                    self.relay_profiles.get(contact.node_id)
                ),
                reverse=True,
            )


        available = [
            contact
            for contact in available
            if (contact.host, contact.port)
            not in used_endpoints
        ]


        available = order_diverse_candidates(
            available,
            mode=self.diversity_mode,
        )

        relays: list[Contact] = []

        for contact in available:
            endpoint = (
                contact.host,
                contact.port,
            )

            if endpoint in used_endpoints:
                continue

            relays.append(contact)
            used_endpoints.add(endpoint)

            if len(relays) == self.relay_count:
                break

        if len(relays) < self.relay_count:
            logger.warning(
                "event=tunnel_route_selection_failed "
                "required=%d available=%d",
                self.relay_count,
                len(relays),
            )

            raise RouteSelectionError(
                "Not enough available relays: "
                f"required={self.relay_count}, "
                f"available={len(relays)}"
            )

        route = TunnelRoute(
            source_node_id=self.local_contact.node_id,
            relay_node_ids=tuple(
                contact.node_id
                for contact in relays
            ),
            destination_node_id=destination_node_id,
            max_hops=self.max_hops,
        )

        selected = SelectedRoute(
            route=route,
            contacts=(
                self.local_contact,
                *relays,
                destination,
            ),
        )

        logger.info(
            "event=tunnel_route_selected "
            "strategy=%s_verified "
            "candidates=%d available=%d "
            "relays=%d hops=%d route=%s",
            self.strategy,
            len(candidates),
            len(available),
            route.relay_count,
            route.hop_count,
            "->".join(
                node_id.hex()
                for node_id in route.nodes
            ),
        )
        diversity = describe_route_diversity(
            selected.relays
        )

        logger.info(
            "event=tunnel_route_diversity "
            "mode=%s strategy=%s "
            "distinct_subnets=%d "
            "unknown_subnets=%d "
            "max_relays_per_subnet=%d "
            "max_subnet_share=%.6f "
            "diversity_ratio=%.6f",
            self.diversity_mode,
            self.strategy,
            diversity["distinct_subnets"],
            diversity["unknown_subnet_count"],
            diversity["max_relays_per_subnet"],
            diversity["max_subnet_share"],
            diversity["diversity_ratio"],
        )

        return selected

    async def select_route(
        self,
        destination_node_id: bytes,
        *,
        excluded_node_ids: set[bytes] | None = None,
    ) -> SelectedRoute:

        validate_node_id(destination_node_id)

        if (
            destination_node_id
            == self.local_contact.node_id
        ):
            raise RouteSelectionError(
                "Destination cannot be the local node"
            )

        excluded = set(excluded_node_ids or ())

        for node_id in excluded:
            validate_node_id(node_id)

        try:
            return await asyncio.wait_for(
                self._select(
                    destination_node_id,
                    excluded,
                ),
                timeout=self.selection_timeout,
            )

        except TimeoutError as exc:
            raise RouteSelectionError(
                "Route selection timed out"
            ) from exc
