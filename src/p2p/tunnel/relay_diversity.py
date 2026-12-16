from __future__ import annotations

from p2p.protocol.contact import Contact
from p2p.tunnel.relay_profiles import get_subnet


DIVERSITY_MODES = frozenset({
    "off",
    "prefer",
    "strict",
})


def validate_diversity_mode(mode: str) -> None:

    if (
        type(mode) is not str
        or mode not in DIVERSITY_MODES
    ):
        raise ValueError(
            "Invalid relay diversity mode"
        )


def order_diverse_candidates(
    candidates: list[Contact],
    *,
    mode: str = "off",
) -> list[Contact]:
    """Preserve priority while preferring distinct subnets."""

    validate_diversity_mode(mode)

    if mode == "off":
        return list(candidates)

    preferred = []

    deferred = []

    seen_subnets: set[str] = set()

    for contact in candidates:

        subnet = get_subnet(contact.host)

        # An unresolved hostname is not proof
        # of an independent IP subnet.
        if subnet is None:

            deferred.append(contact)

            continue

        if subnet in seen_subnets:

            deferred.append(contact)

            continue

        preferred.append(contact)

        seen_subnets.add(subnet)

    if mode == "strict":

        return preferred

    return preferred + deferred


def describe_route_diversity(
    relays: list[Contact] | tuple[Contact, ...],
) -> dict:
    """Calculate subnet concentration metrics."""

    counts: dict[str, int] = {}

    unknown = 0

    for contact in relays:

        subnet = get_subnet(contact.host)

        if subnet is None:

            unknown += 1

            continue

        counts[subnet] = counts.get(
            subnet,
            0,
        ) + 1

    total = len(relays)

    distinct = len(counts)

    max_count = max(
        counts.values(),
        default=0,
    )

    return {
        "relay_count": total,

        "distinct_subnets": distinct,

        "unknown_subnet_count": unknown,

        "subnet_counts": dict(
            sorted(counts.items())
        ),

        "max_relays_per_subnet": max_count,

        "max_subnet_share": (
            max_count / total
            if total
            else 0.0
        ),

        "diversity_ratio": (
            distinct / total
            if total
            else 0.0
        ),

        "all_distinct_subnets": (
            total > 0
            and unknown == 0
            and distinct == total
        ),
    }