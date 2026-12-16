"""Sprint 7: explicit secure route console tests."""

from __future__ import annotations

import json

from unittest.mock import AsyncMock

import pytest

from p2p.cli.console import NodeConsole
from p2p.protocol.payload_codec import PayloadError

from test_tunnel_build_ake import (
    tunnel_nodes,
    make_selected_route,
    assert_all_active,
)


def make_route_document(nodes):

    contacts = []

    for node in nodes:

        contact = node.local_contact

        contacts.append({
            "node_id": contact.node_id.hex(),
            "identity_algorithm": (
                contact.identity_algorithm
            ),
            "identity_public_key": (
                contact.identity_public_key.hex()
            ),
            "host": contact.host,
            "port": contact.port,
        })

    return {
        "schema_version": 1,
        "contacts": contacts,
    }


def save_route(tmp_path, document):

    path = tmp_path / "fixed_route.json"

    path.write_text(
        json.dumps(
            document,
            indent=2,
        ),
        encoding="utf-8",
    )

    return path


def extract_tunnel_id(output):

    for line in output.splitlines():

        if line.startswith("TunnelID:"):

            value = line.split(
                ":",
                1,
            )[1].strip()

            tunnel_id = bytes.fromhex(value)

            assert len(tunnel_id) == 16

            return tunnel_id

    raise AssertionError(
        "TunnelID not found in console output"
    )


# --------------------------------------------------
# 1. Successful fixed-route tunnel
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_success(
        tunnel_nodes,
        tmp_path,
        capsys,
):

    source = tunnel_nodes[0]

    destination = tunnel_nodes[-1]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    path = save_route(
        tmp_path,
        document,
    )

    assert "connectroute" in console.commands

    await console.commands["connectroute"](
        [str(path)]
    )

    output = capsys.readouterr().out

    assert (
        "Fixed secure tunnel established"
        in output
    )

    assert "E2E: established" in output

    assert "Relays: 3" in output

    assert "Hops: 4" in output

    tunnel_id = extract_tunnel_id(output)

    entry = source.tunnel_storage.require(
        tunnel_id
    )

    assert_all_active(
        tunnel_nodes,
        entry.tunnel,
    )

    assert source.is_tunnel_e2e_established(
        tunnel_id
    )

    assert destination.is_tunnel_e2e_established(
        tunnel_id
    )

    for relay in tunnel_nodes[1:-1]:

        assert not relay.is_tunnel_e2e_established(
            tunnel_id
        )


# --------------------------------------------------
# 2. Invalid public key
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_invalid_public_key(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    document["contacts"][1][
        "identity_public_key"
    ] = "00" * 32

    path = save_route(
        tmp_path,
        document,
    )

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        (ValueError, PayloadError)
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 3. Invalid NodeID
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_invalid_node_id(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    document["contacts"][2][
        "node_id"
    ] = "00" * 32

    path = save_route(
        tmp_path,
        document,
    )

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        (ValueError, PayloadError)
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 4. Duplicate participant
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_duplicate_participant(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    document["contacts"][2] = dict(
        document["contacts"][1]
    )

    path = save_route(
        tmp_path,
        document,
    )

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        ValueError,
        match="Duplicate route participant",
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 5. Duplicate endpoint
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_duplicate_endpoint(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    document["contacts"][2]["host"] = (
        document["contacts"][1]["host"]
    )

    document["contacts"][2]["port"] = (
        document["contacts"][1]["port"]
    )

    path = save_route(
        tmp_path,
        document,
    )

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        ValueError,
        match="Duplicate route endpoint",
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 6. Wrong route source
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_wrong_source(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    contacts = document["contacts"]

    contacts[0], contacts[1] = (
        contacts[1],
        contacts[0],
    )

    path = save_route(
        tmp_path,
        document,
    )

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        ValueError,
        match="Route source does not match",
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 7. Invalid relay count
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_invalid_relay_count(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    del document["contacts"][2]

    path = save_route(
        tmp_path,
        document,
    )

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        ValueError,
        match="Expected 5 contacts",
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 8. Missing route file
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_missing_file(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    path = tmp_path / "missing.json"

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        ValueError,
        match="Route file does not exist",
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 9. Invalid JSON
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_invalid_json(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    path = tmp_path / "invalid.json"

    path.write_text(
        "{ invalid json",
        encoding="utf-8",
    )

    build = AsyncMock()

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    with pytest.raises(
        json.JSONDecodeError
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_not_awaited()


# --------------------------------------------------
# 10. E2E failure cleanup
# --------------------------------------------------

@pytest.mark.asyncio
async def test_connectroute_e2e_failure_cleanup(
        tunnel_nodes,
        tmp_path,
        monkeypatch,
        capsys,
):

    source = tunnel_nodes[0]

    console = NodeConsole(source)

    document = make_route_document(
        tunnel_nodes
    )

    path = save_route(
        tmp_path,
        document,
    )

    selected = make_selected_route(
        tunnel_nodes
    )

    tunnel = (
        await source.tunnel_manager
        .build_selected_route(selected)
    )

    build = AsyncMock(
        return_value=tunnel
    )

    establish = AsyncMock(
        side_effect=RuntimeError(
            "Simulated E2E failure"
        )
    )

    close = AsyncMock(
        wraps=source.close_tunnel
    )

    monkeypatch.setattr(
        source.tunnel_manager,
        "build_selected_route",
        build,
    )

    monkeypatch.setattr(
        source,
        "establish_tunnel_e2e",
        establish,
    )

    monkeypatch.setattr(
        source,
        "close_tunnel",
        close,
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated E2E failure",
    ):

        await console._connectroute(
            [str(path)]
        )

    build.assert_awaited_once()

    establish.assert_awaited_once_with(
        tunnel.tunnel_id
    )

    close.assert_awaited_once_with(
        tunnel.tunnel_id,
        reason="fixed_route_e2e_failed",
    )

    assert not source.is_tunnel_e2e_established(
        tunnel.tunnel_id
    )

    output = capsys.readouterr().out

    assert (
        "Fixed secure tunnel established"
        not in output
    )