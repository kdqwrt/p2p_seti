from __future__ import annotations

import logging
import time
from dataclasses import dataclass, replace

from p2p.tunnel.models import (
    Tunnel,
    TunnelState,
)


logger = logging.getLogger(__name__)


class TunnelStateError(RuntimeError):
    """Ошибка управления состоянием туннеля."""


ALLOWED_TRANSITIONS = {
    TunnelState.BUILDING: frozenset({
        TunnelState.ACTIVE,
        TunnelState.CLOSING,
        TunnelState.DEAD,
    }),
    TunnelState.ACTIVE: frozenset({
        TunnelState.DEGRADED,
        TunnelState.CLOSING,
    }),
    TunnelState.DEGRADED: frozenset({
        TunnelState.CLOSING,
        TunnelState.DEAD,
    }),
    TunnelState.CLOSING: frozenset({
        TunnelState.DEAD,
    }),
    TunnelState.DEAD: frozenset(),
}


@dataclass(frozen=True, slots=True)
class TunnelTransition:
    """Запись об изменении состояния."""

    tunnel_id: bytes
    previous_state: TunnelState
    new_state: TunnelState
    reason: str
    timestamp: float


class TunnelStateMachine:
    """Конечный автомат состояний туннеля."""

    def __init__(self, tunnel: Tunnel) -> None:
        if not isinstance(tunnel, Tunnel):
            raise TunnelStateError(
                "Invalid tunnel"
            )

        if tunnel.state != TunnelState.BUILDING:
            raise TunnelStateError(
                "New state machine requires BUILDING state"
            )

        self._tunnel = tunnel

        self._confirmed_nodes: set[bytes] = set()

        self._history: list[TunnelTransition] = []

    @property
    def tunnel(self) -> Tunnel:
        return self._tunnel

    @property
    def state(self) -> TunnelState:
        return self._tunnel.state

    @property
    def required_confirmations(self) -> frozenset[bytes]:
        return frozenset(
            self._tunnel.route.nodes[1:]
        )

    @property
    def confirmed_nodes(self) -> frozenset[bytes]:
        return frozenset(
            self._confirmed_nodes
        )

    @property
    def pending_confirmations(self) -> frozenset[bytes]:
        return (
            self.required_confirmations
            - self.confirmed_nodes
        )

    @property
    def history(self) -> tuple[TunnelTransition, ...]:
        return tuple(self._history)

    @property
    def is_active(self) -> bool:
        return (
            self.state == TunnelState.ACTIVE
            and not self._tunnel.is_expired()
        )

    def can_transition(
        self,
        new_state: TunnelState,
    ) -> bool:
        if not isinstance(new_state, TunnelState):
            return False

        return new_state in ALLOWED_TRANSITIONS[
            self.state
        ]

    def _transition(
        self,
        new_state: TunnelState,
        reason: str,
    ) -> Tunnel:
        if not isinstance(reason, str) or not reason.strip():
            raise TunnelStateError(
                "Transition reason is required"
            )

        if not self.can_transition(new_state):
            raise TunnelStateError(
                f"Invalid transition: "
                f"{self.state.value} -> {new_state.value}"
            )

        previous_state = self.state

        self._tunnel = replace(
            self._tunnel,
            state=new_state,
        )

        event = TunnelTransition(
            tunnel_id=self._tunnel.tunnel_id,
            previous_state=previous_state,
            new_state=new_state,
            reason=reason,
            timestamp=time.time(),
        )

        self._history.append(event)

        logger.info(
            "event=tunnel_state_changed "
            "tunnel_id=%s previous_state=%s "
            "new_state=%s reason=%s",
            self._tunnel.tunnel_id.hex(),
            previous_state.value,
            new_state.value,
            reason,
        )

        return self._tunnel

    def confirm_node(
        self,
        node_id: bytes,
    ) -> bool:
        """Регистрирует подтверждение участника."""

        if self.state != TunnelState.BUILDING:
            raise TunnelStateError(
                "Confirmations require BUILDING state"
            )

        if self._tunnel.is_expired():
            self.expire()
            raise TunnelStateError(
                "Tunnel has expired"
            )

        if (
            not isinstance(node_id, bytes)
            or node_id not in self.required_confirmations
        ):
            raise TunnelStateError(
                "Node is not a required participant"
            )

        if node_id in self._confirmed_nodes:
            return False

        self._confirmed_nodes.add(node_id)

        logger.info(
            "event=tunnel_node_confirmed "
            "tunnel_id=%s node_id=%s "
            "confirmed=%d required=%d",
            self._tunnel.tunnel_id.hex(),
            node_id.hex(),
            len(self._confirmed_nodes),
            len(self.required_confirmations),
        )

        return True

    def activate(self) -> Tunnel:
        """Активирует полностью подтверждённый туннель."""

        if self.state != TunnelState.BUILDING:
            raise TunnelStateError(
                "Activation requires BUILDING state"
            )

        if self._tunnel.is_expired():
            self.expire()
            raise TunnelStateError(
                "Tunnel has expired"
            )

        if self.pending_confirmations:
            raise TunnelStateError(
                "Not all participants confirmed"
            )

        return self._transition(
            TunnelState.ACTIVE,
            "all_participants_confirmed",
        )

    def fail_build(
        self,
        reason: str = "build_failed",
    ) -> Tunnel:
        """Завершает неудачное построение."""

        if self.state != TunnelState.BUILDING:
            raise TunnelStateError(
                "Build failure requires BUILDING state"
            )

        return self._transition(
            TunnelState.DEAD,
            reason,
        )

    def mark_degraded(
        self,
        reason: str = "relay_failure",
    ) -> Tunnel:
        """Отмечает отказ активного туннеля."""

        return self._transition(
            TunnelState.DEGRADED,
            reason,
        )

    def begin_close(
        self,
        reason: str = "close_requested",
    ) -> Tunnel:
        """Начинает закрытие туннеля."""

        return self._transition(
            TunnelState.CLOSING,
            reason,
        )

    def finish_close(
        self,
        reason: str = "cleanup_completed",
    ) -> Tunnel:
        """Завершает закрытие туннеля."""

        if self.state != TunnelState.CLOSING:
            raise TunnelStateError(
                "Cleanup requires CLOSING state"
            )

        return self._transition(
            TunnelState.DEAD,
            reason,
        )

    def terminate_degraded(
        self,
        reason: str = "unrecoverable_failure",
    ) -> Tunnel:
        """Завершает аварийный туннель."""

        if self.state != TunnelState.DEGRADED:
            raise TunnelStateError(
                "Termination requires DEGRADED state"
            )

        return self._transition(
            TunnelState.DEAD,
            reason,
        )

    def expire(
        self,
        now: float | None = None,
    ) -> bool:
        """Обрабатывает истечение TTL."""

        if not self._tunnel.is_expired(now):
            return False

        if self.state == TunnelState.DEAD:
            return False

        if self.state == TunnelState.BUILDING:
            self.fail_build("ttl_expired")

        elif self.state in (
            TunnelState.ACTIVE,
            TunnelState.DEGRADED,
        ):
            self.begin_close("ttl_expired")

        elif self.state == TunnelState.CLOSING:
            return False

        return True
