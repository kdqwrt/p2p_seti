import pytest

from p2p.tunnel.models import (
    Tunnel,
    TunnelRoute,
    TunnelState,
)

from p2p.tunnel.state_machine import (
    TunnelStateMachine,
    TunnelStateError,
)


def node_id(number: int) -> bytes:
    return number.to_bytes(32, "big")


@pytest.fixture
def route():
    return TunnelRoute(
        source_node_id=node_id(1),
        relay_node_ids=(
            node_id(2),
            node_id(3),
            node_id(4),
        ),
        destination_node_id=node_id(5),
    )


@pytest.fixture
def machine(route):
    return TunnelStateMachine(
        Tunnel(route=route)
    )


def activate_machine(machine):
    for participant in machine.required_confirmations:
        machine.confirm_node(participant)

    machine.activate()

    return machine


def test_initial_state(machine):
    assert machine.state == TunnelState.BUILDING
    assert not machine.is_active
    assert machine.history == ()


def test_required_confirmations(machine):
    assert machine.required_confirmations == frozenset({
        node_id(2),
        node_id(3),
        node_id(4),
        node_id(5),
    })


def test_confirm_relay(machine):
    assert machine.confirm_node(node_id(2))
    assert node_id(2) in machine.confirmed_nodes


def test_duplicate_confirmation(machine):
    assert machine.confirm_node(node_id(2))
    assert not machine.confirm_node(node_id(2))
    assert len(machine.confirmed_nodes) == 1


def test_reject_unknown_participant(machine):
    with pytest.raises(TunnelStateError):
        machine.confirm_node(node_id(99))


def test_reject_source_confirmation(machine):
    with pytest.raises(TunnelStateError):
        machine.confirm_node(node_id(1))


def test_pending_confirmations(machine):
    machine.confirm_node(node_id(2))

    assert machine.pending_confirmations == frozenset({
        node_id(3),
        node_id(4),
        node_id(5),
    })


def test_reject_activation_without_confirmations(machine):
    with pytest.raises(
        TunnelStateError,
        match="Not all participants",
    ):
        machine.activate()


def test_reject_activation_without_destination(machine):
    for number in (2, 3, 4):
        machine.confirm_node(node_id(number))

    with pytest.raises(TunnelStateError):
        machine.activate()


def test_activate_after_all_confirmations(machine):
    activate_machine(machine)

    assert machine.state == TunnelState.ACTIVE
    assert machine.is_active


def test_activation_preserves_tunnel_id(machine):
    original_id = machine.tunnel.tunnel_id

    activate_machine(machine)

    assert machine.tunnel.tunnel_id == original_id


def test_activation_preserves_route(machine):
    original_route = machine.tunnel.route

    activate_machine(machine)

    assert machine.tunnel.route == original_route


def test_activation_preserves_creation_time(machine):
    original_time = machine.tunnel.created_at

    activate_machine(machine)

    assert machine.tunnel.created_at == original_time


def test_reject_confirmation_after_activation(machine):
    activate_machine(machine)

    with pytest.raises(TunnelStateError):
        machine.confirm_node(node_id(2))


def test_active_to_degraded(machine):
    activate_machine(machine)

    machine.mark_degraded()

    assert machine.state == TunnelState.DEGRADED
    assert not machine.is_active


def test_degraded_cannot_reactivate(machine):
    activate_machine(machine)
    machine.mark_degraded()

    with pytest.raises(TunnelStateError):
        machine.activate()


def test_build_failure(machine):
    machine.fail_build()

    assert machine.state == TunnelState.DEAD


def test_close_building_tunnel(machine):
    machine.begin_close()
    machine.finish_close()

    assert machine.state == TunnelState.DEAD


def test_close_active_tunnel(machine):
    activate_machine(machine)

    machine.begin_close()

    assert machine.state == TunnelState.CLOSING

    machine.finish_close()

    assert machine.state == TunnelState.DEAD


def test_close_degraded_tunnel(machine):
    activate_machine(machine)
    machine.mark_degraded()
    machine.begin_close()
    machine.finish_close()

    assert machine.state == TunnelState.DEAD


def test_terminate_degraded_tunnel(machine):
    activate_machine(machine)
    machine.mark_degraded()
    machine.terminate_degraded()

    assert machine.state == TunnelState.DEAD


def test_reject_invalid_transition(machine):
    with pytest.raises(TunnelStateError):
        machine.mark_degraded()


def test_reject_cleanup_without_closing(machine):
    with pytest.raises(TunnelStateError):
        machine.finish_close()


def test_dead_state_is_terminal(machine):
    machine.fail_build()

    for state in TunnelState:
        assert not machine.can_transition(state)


def test_transition_history(machine):
    activate_machine(machine)
    machine.mark_degraded()
    machine.begin_close()
    machine.finish_close()

    assert [
        event.new_state
        for event in machine.history
    ] == [
        TunnelState.ACTIVE,
        TunnelState.DEGRADED,
        TunnelState.CLOSING,
        TunnelState.DEAD,
    ]


def test_transition_reason(machine):
    machine.fail_build("relay_unavailable")

    assert machine.history[-1].reason == (
        "relay_unavailable"
    )


def test_transition_timestamp(machine):
    machine.fail_build()

    assert machine.history[-1].timestamp > 0


def test_state_change_logged(machine, caplog):
    with caplog.at_level("INFO"):
        activate_machine(machine)

    assert "event=tunnel_state_changed" in caplog.text
    assert "new_state=ACTIVE" in caplog.text


def test_expire_building_tunnel(route):
    machine = TunnelStateMachine(
        Tunnel(
            route=route,
            created_at=1000.0,
            ttl_seconds=300,
        )
    )

    assert machine.expire(now=1300.0)
    assert machine.state == TunnelState.DEAD


def test_expire_active_tunnel(machine):
    activate_machine(machine)

    assert machine.expire(
        now=machine.tunnel.expires_at
    )

    assert machine.state == TunnelState.CLOSING


def test_expire_degraded_tunnel(machine):
    activate_machine(machine)
    machine.mark_degraded()

    assert machine.expire(
        now=machine.tunnel.expires_at
    )

    assert machine.state == TunnelState.CLOSING


def test_no_expiration_before_deadline(machine):
    assert not machine.expire(
        now=machine.tunnel.created_at
    )

    assert machine.state == TunnelState.BUILDING


def test_expired_tunnel_cannot_activate(route):
    machine = TunnelStateMachine(
        Tunnel(
            route=route,
            created_at=1000.0,
            ttl_seconds=300,
        )
    )

    with pytest.raises(
        TunnelStateError,
        match="expired",
    ):
        machine.activate()

    assert machine.state == TunnelState.DEAD


def test_expiration_is_idempotent(machine):
    deadline = machine.tunnel.expires_at

    assert machine.expire(now=deadline)
    assert not machine.expire(now=deadline)

    assert len(machine.history) == 1
