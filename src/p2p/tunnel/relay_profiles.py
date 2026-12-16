"""Sprint 7: local relay performance profiles."""

from __future__ import annotations

import ipaddress
import math
import time

from dataclasses import dataclass

from p2p.protocol.contact import Contact, validate_contact


DEFAULT_EMA_ALPHA = 0.2
DEFAULT_MAX_PROFILES = 4096
DEFAULT_PROFILE_TTL_SECONDS = 3600


def get_subnet(host: str) -> str | None:
    """Return a normalized IPv4 /24 or IPv6 /64 subnet."""

    try:
        address = ipaddress.ip_address(host)

    except ValueError:
        # Hostnames are not treated as verified IP subnets.
        return None

    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            address = address.ipv4_mapped

    prefix = 24 if address.version == 4 else 64

    network = ipaddress.ip_network(
        f"{address}/{prefix}",
        strict=False,
    )

    return str(network)


def validate_alpha(alpha: float) -> None:

    if (
        type(alpha) not in (int, float)
        or not math.isfinite(alpha)
        or not 0 < alpha <= 1
    ):
        raise ValueError("Invalid EMA coefficient")


@dataclass(slots=True)
class RelayProfile:
    """Locally observed performance of a relay candidate."""

    node_id: bytes
    host: str
    port: int

    successes: int = 0
    failures: int = 0

    latency_ema_ms: float | None = None

    success_ema: float | None = None

    consecutive_failures: int = 0

    last_observed_ns: int | None = None

    last_observed_monotonic: float | None = None

    def __post_init__(self) -> None:

        if (
            type(self.node_id) is not bytes
            or len(self.node_id) != 32
        ):
            raise ValueError("Invalid relay NodeID")

        if type(self.host) is not str or not self.host:
            raise ValueError("Invalid relay host")

        if (
            type(self.port) is not int
            or not 1 <= self.port <= 65535
        ):
            raise ValueError("Invalid relay port")

    @property
    def observations(self) -> int:

        return self.successes + self.failures

    @property
    def success_rate(self) -> float | None:

        if not self.observations:
            return None

        return self.successes / self.observations

    @property
    def subnet(self) -> str | None:

        return get_subnet(self.host)

    def observe(
        self,
        *,
        successful: bool,
        latency_ms: float | None = None,
        alpha: float = DEFAULT_EMA_ALPHA,
    ) -> None:

        validate_alpha(alpha)

        if type(successful) is not bool:
            raise ValueError("Invalid observation status")

        if successful:

            if (
                type(latency_ms) not in (int, float)
                or not math.isfinite(latency_ms)
                or latency_ms < 0
            ):
                raise ValueError("Invalid latency")

        elif latency_ms is not None:

            raise ValueError(
                "Failed observation must not contain latency"
            )

        sample = 1.0 if successful else 0.0

        if self.success_ema is None:

            self.success_ema = sample

        else:

            self.success_ema = (
                alpha * sample
                + (1 - alpha) * self.success_ema
            )

        if successful:

            self.successes += 1

            self.consecutive_failures = 0

            if self.latency_ema_ms is None:

                self.latency_ema_ms = float(latency_ms)

            else:

                self.latency_ema_ms = (
                    alpha * latency_ms
                    + (1 - alpha) * self.latency_ema_ms
                )

        else:

            self.failures += 1

            self.consecutive_failures += 1

        self.last_observed_ns = time.time_ns()

        self.last_observed_monotonic = time.monotonic()

    def to_dict(self) -> dict:

        return {
            "node_id": self.node_id.hex(),
            "host": self.host,
            "port": self.port,
            "subnet": self.subnet,
            "observations": self.observations,
            "successes": self.successes,
            "failures": self.failures,
            "success_rate": self.success_rate,
            "success_ema": self.success_ema,
            "latency_ema_ms": self.latency_ema_ms,
            "consecutive_failures": self.consecutive_failures,
            "last_observed_ns": self.last_observed_ns,
        }


class RelayProfileStore:
    """Bounded in-memory storage of local relay profiles."""

    def __init__(
        self,
        *,
        alpha: float = DEFAULT_EMA_ALPHA,
        max_profiles: int = DEFAULT_MAX_PROFILES,
        ttl_seconds: float = DEFAULT_PROFILE_TTL_SECONDS,
    ) -> None:

        validate_alpha(alpha)

        if (
            type(max_profiles) is not int
            or max_profiles <= 0
        ):
            raise ValueError("Invalid profile limit")

        if (
            type(ttl_seconds) not in (int, float)
            or not math.isfinite(ttl_seconds)
            or ttl_seconds <= 0
        ):
            raise ValueError("Invalid profile TTL")

        self.alpha = float(alpha)

        self.max_profiles = max_profiles

        self.ttl_seconds = float(ttl_seconds)

        self._profiles: dict[bytes, RelayProfile] = {}

    def __len__(self) -> int:

        return len(self._profiles)

    def cleanup_expired(
        self,
        *,
        now: float | None = None,
    ) -> int:

        if now is None:

            now = time.monotonic()

        expired = [
            node_id

            for node_id, profile in self._profiles.items()

            if (
                profile.last_observed_monotonic is not None
                and now - profile.last_observed_monotonic
                >= self.ttl_seconds
            )
        ]

        for node_id in expired:

            del self._profiles[node_id]

        return len(expired)

    def get(
        self,
        node_id: bytes,
    ) -> RelayProfile | None:

        self.cleanup_expired()

        return self._profiles.get(node_id)

    def observe(
        self,
        contact: Contact,
        *,
        successful: bool,
        latency_ms: float | None = None,
    ) -> RelayProfile:

        validate_contact(contact)

        if contact.identity_algorithm != "ed25519":

            raise ValueError(
                "Relay profile requires Ed25519 identity"
            )

        self.cleanup_expired()

        profile = self._profiles.get(
            contact.node_id
        )

        is_new = profile is None

        if is_new:

            profile = RelayProfile(
                node_id=contact.node_id,
                host=contact.host,
                port=contact.port,
            )

        # Validate and apply the sample before modifying
        # storage capacity or the recorded address.

        profile.observe(
            successful=successful,
            latency_ms=latency_ms,
            alpha=self.alpha,
        )

        profile.host = contact.host

        profile.port = contact.port

        if is_new:

            if len(self._profiles) >= self.max_profiles:

                oldest = min(
                    self._profiles,
                    key=lambda key: (
                        self._profiles[key]
                        .last_observed_monotonic
                    ),
                )

                del self._profiles[oldest]

            self._profiles[contact.node_id] = profile

        return profile

    def snapshot(self) -> list[dict]:

        self.cleanup_expired()

        return [
            self._profiles[node_id].to_dict()

            for node_id in sorted(self._profiles)
        ]