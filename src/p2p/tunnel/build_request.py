from __future__ import annotations

import math
import time

from dataclasses import dataclass

from p2p.identity.identity import NodeIdentity
from p2p.protocol.constants import MessageType

from p2p.tunnel.models import (
    DEFAULT_MAX_HOPS,
    DEFAULT_TUNNEL_TTL,
    Tunnel,
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.route_selector import SelectedRoute

from p2p.tunnel.build_proof import (
    BuildProofError,
    create_confirmation,
    verify_confirmation,
)

from p2p.tunnel.messages import (
    encode_tunnel_message,
    decode_tunnel_message,
)


MAX_CLOCK_SKEW_MS = 5000

# Верхняя граница времени: 1 января 2100 года.
MAX_BUILD_TIMESTAMP_MS = 4102444800000


class BuildRequestError(ValueError):
    """Некорректный запрос построения туннеля."""


@dataclass(frozen=True, slots=True)
class VerifiedBuildRequest:
    """Проверенный запрос построения."""

    tunnel: Tunnel
    selected: SelectedRoute
    hop_index: int
    created_at_ms: int
    source_signature: bytes

    @property
    def local_contact(self):
        return self.selected.contacts[self.hop_index]

    @property
    def previous_contact(self):
        return self.selected.contacts[
            self.hop_index - 1
        ]

    @property
    def next_contact(self):
        next_index = self.hop_index + 1

        if next_index >= len(self.selected.contacts):
            return None

        return self.selected.contacts[next_index]

    @property
    def is_destination(self) -> bool:
        return self.next_contact is None

    def forward_payload(self) -> dict:
        """Формирует запрос следующему участнику."""

        if self.is_destination:
            raise BuildRequestError(
                "Destination cannot forward BUILD"
            )

        return {
            "tunnel_id": self.tunnel.tunnel_id,
            "route": list(self.selected.contacts),
            "ttl_seconds": self.tunnel.ttl_seconds,
            "hop_index": self.hop_index + 1,
            "created_at_ms": self.created_at_ms,
            "source_signature": self.source_signature,
        }


def create_build_request(
    identity: NodeIdentity,
    selected: SelectedRoute,
    *,
    ttl_seconds: int = DEFAULT_TUNNEL_TTL,
    now: float | None = None,
) -> tuple[Tunnel, dict]:
    """Создаёт туннель и подписанный BUILD-запрос."""

    if identity.node_id != selected.source.node_id:
        raise BuildRequestError(
            "Only source can create BUILD"
        )

    if now is None:
        now = time.time()

    if (
        isinstance(now, bool)
        or not isinstance(now, (int, float))
        or not math.isfinite(now)
        or now <= 0
        or now > MAX_BUILD_TIMESTAMP_MS / 1000
    ):
        raise BuildRequestError(
            "Invalid creation time"
        )

    created_at_ms = round(now * 1000)

    if not 1 <= created_at_ms <= MAX_BUILD_TIMESTAMP_MS:
        raise BuildRequestError(
            "Invalid creation timestamp"
        )

    tunnel = Tunnel(
        route=selected.route,
        ttl_seconds=ttl_seconds,
        created_at=created_at_ms / 1000,
    )

    confirmation = create_confirmation(
        identity,
        tunnel,
        selected,
    )

    payload = {
        "tunnel_id": tunnel.tunnel_id,
        "route": list(selected.contacts),
        "ttl_seconds": tunnel.ttl_seconds,
        "hop_index": 1,
        "created_at_ms": created_at_ms,
        "source_signature": confirmation["signature"],
    }

    # Проверяем соответствие сетевому формату.
    encode_tunnel_message(
        MessageType.TUNNEL_BUILD,
        payload,
    )

    return tunnel, payload


def verify_build_request(
    payload: dict,
    *,
    local_node_id: bytes,
    peer_node_id: bytes,
    max_hops: int = DEFAULT_MAX_HOPS,
    max_ttl_seconds: int = DEFAULT_TUNNEL_TTL,
    now: float | None = None,
) -> VerifiedBuildRequest:
    """Проверяет входящий запрос построения."""

    if now is None:
        now = time.time()

    if (
        isinstance(now, bool)
        or not isinstance(now, (int, float))
        or not math.isfinite(now)
        or now <= 0
        or now > MAX_BUILD_TIMESTAMP_MS / 1000
    ):
        raise BuildRequestError(
            "Invalid current time"
        )

    if (
        type(max_hops) is not int
        or not 4 <= max_hops <= 255
    ):
        raise BuildRequestError(
            "Invalid max_hops"
        )

    if (
        type(max_ttl_seconds) is not int
        or not 1 <= max_ttl_seconds <= 0xFFFFFFFF
    ):
        raise BuildRequestError(
            "Invalid max_ttl_seconds"
        )

    # Повторно проверяем структуру запроса.
    encoded = encode_tunnel_message(
        MessageType.TUNNEL_BUILD,
        payload,
    )

    payload = decode_tunnel_message(
        MessageType.TUNNEL_BUILD,
        encoded,
    )

    contacts = tuple(payload["route"])

    hop_index = payload["hop_index"]
    created_at_ms = payload["created_at_ms"]
    ttl_seconds = payload["ttl_seconds"]

    if len(contacts) - 1 > max_hops:
        raise BuildRequestError(
            "Route exceeds max_hops"
        )

    if ttl_seconds > max_ttl_seconds:
        raise BuildRequestError(
            "TTL exceeds local limit"
        )

    if created_at_ms > MAX_BUILD_TIMESTAMP_MS:
        raise BuildRequestError(
            "Invalid creation timestamp"
        )

    now_ms = round(now * 1000)

    if created_at_ms > now_ms + MAX_CLOCK_SKEW_MS:
        raise BuildRequestError(
            "BUILD creation time is in the future"
        )

    expires_at_ms = (
        created_at_ms + ttl_seconds * 1000
    )

    if now_ms >= expires_at_ms:
        raise BuildRequestError(
            "BUILD request has expired"
        )

    if contacts[hop_index].node_id != local_node_id:
        raise BuildRequestError(
            "BUILD addressed to another node"
        )

    if contacts[hop_index - 1].node_id != peer_node_id:
        raise BuildRequestError(
            "Unexpected previous hop"
        )

    if any(
        contact.identity_algorithm != "ed25519"
        for contact in contacts
    ):
        raise BuildRequestError(
            "Ed25519 identity is required"
        )

    endpoints = {
        (contact.host, contact.port)
        for contact in contacts
    }

    if len(endpoints) != len(contacts):
        raise BuildRequestError(
            "Duplicate route endpoints"
        )

    route = TunnelRoute(
        source_node_id=contacts[0].node_id,
        relay_node_ids=tuple(
            contact.node_id
            for contact in contacts[1:-1]
        ),
        destination_node_id=contacts[-1].node_id,
        max_hops=max_hops,
    )

    selected = SelectedRoute(
        route=route,
        contacts=contacts,
    )

    tunnel = Tunnel(
        route=route,
        tunnel_id=payload["tunnel_id"],
        ttl_seconds=ttl_seconds,
        created_at=created_at_ms / 1000,
        state=TunnelState.BUILDING,
    )

    source_confirmation = {
        "node_id": contacts[0].node_id,
        "hop_index": 0,
        "signature": payload["source_signature"],
    }

    try:
        verify_confirmation(
            source_confirmation,
            tunnel,
            selected,
        )

    except BuildProofError as exc:
        raise BuildRequestError(
            "Invalid source signature"
        ) from exc

    return VerifiedBuildRequest(
        tunnel=tunnel,
        selected=selected,
        hop_index=hop_index,
        created_at_ms=created_at_ms,
        source_signature=payload["source_signature"],
    )


class BuildReplayGuard:
    """Защита от повторного принятия BUILD-запросов.

    Хранит принятые TunnelID до истечения их TTL.
    """

    def __init__(
        self,
        max_entries: int = 10000,
    ) -> None:
        if (
            type(max_entries) is not int
            or max_entries <= 0
        ):
            raise ValueError(
                "Invalid max_entries"
            )

        self.max_entries = max_entries
        self._entries: dict[bytes, float] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def cleanup(
        self,
        now: float | None = None,
    ) -> int:
        if now is None:
            now = time.time()

        expired = [
            tunnel_id
            for tunnel_id, expires_at
            in self._entries.items()
            if now >= expires_at
        ]

        for tunnel_id in expired:
            del self._entries[tunnel_id]

        return len(expired)

    def accept(
        self,
        request: VerifiedBuildRequest,
        *,
        now: float | None = None,
    ) -> None:
        """Регистрирует проверенный BUILD ровно один раз."""

        if not isinstance(request, VerifiedBuildRequest):
            raise BuildRequestError(
                "Verified BUILD request required"
            )

        if now is None:
            now = time.time()

        self.cleanup(now)

        tunnel = request.tunnel

        if tunnel.is_expired(now):
            raise BuildRequestError(
                "BUILD request has expired"
            )

        if tunnel.tunnel_id in self._entries:
            raise BuildRequestError(
                "Duplicate BUILD request"
            )

        if len(self._entries) >= self.max_entries:
            raise BuildRequestError(
                "BUILD replay guard capacity exceeded"
            )

        self._entries[tunnel.tunnel_id] = (
            tunnel.expires_at
        )
