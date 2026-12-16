import hashlib
import json

import pytest

from types import SimpleNamespace
from unittest.mock import AsyncMock

from p2p.cli.console import NodeConsole

from test_file_network_ake import (
    file_nodes,
    create_file_tunnel,
)


pytestmark = pytest.mark.asyncio


FILE_COMMANDS = {
    "sendfile",
    "sendfileto",
    "sendfilealias",
    "files",
    "transfers",
    "filequota",
    "filetest",
    "filecheck",
}


def parse_diagnostic(output, command):
    records = []

    for line in output.splitlines():
        if line.startswith("DIAGNOSTIC_JSON "):
            record = json.loads(
                line.removeprefix("DIAGNOSTIC_JSON ")
            )

            if record["command"] == command:
                records.append(record)

    assert len(records) == 1

    return records[0]


async def test_file_console_commands(
    file_nodes,
    capsys,
):
    console = NodeConsole(file_nodes[0])

    assert FILE_COMMANDS.issubset(console.commands)

    await console.execute("help")

    output = capsys.readouterr().out

    for command in FILE_COMMANDS:
        assert command in output


@pytest.mark.parametrize(
    "command",
    ["files", "transfers"],
)
async def test_file_console_empty_storage(
    file_nodes,
    capsys,
    command,
):
    console = NodeConsole(file_nodes[0])

    await console.execute(command)

    output = capsys.readouterr().out

    assert json.loads(output) == []


async def test_file_console_quota(
    file_nodes,
    capsys,
):
    console = NodeConsole(file_nodes[0])

    await console.execute("filequota")

    usage = json.loads(
        capsys.readouterr().out
    )

    assert usage["completed_bytes"] == 0
    assert usage["reserved_bytes"] == 0
    assert usage["total_bytes"] == 0
    assert usage["active_transfers"] == 0

    assert usage["max_storage_bytes"] == (
        800 * 1024 * 1024
    )

    assert usage["available_quota_bytes"] == (
        usage["max_storage_bytes"]
    )


@pytest.mark.parametrize(
    "command",
    [
        "sendfile",
        "sendfileto",
        "sendfilealias",
        "filetest",
        "filecheck",
        "files extra",
        "transfers extra",
        "filequota extra",
    ],
)
async def test_file_console_invalid_arguments(
    file_nodes,
    capsys,
    command,
):
    console = NodeConsole(file_nodes[0])

    await console.execute(command)

    output = capsys.readouterr().out

    assert "Error:" in output


@pytest.mark.parametrize(
    "command",
    [
        "files",
        "transfers",
        "filequota",
    ],
)
async def test_file_console_disabled_service(
    file_nodes,
    capsys,
    command,
):
    console = NodeConsole(file_nodes[1])

    await console.execute(command)

    output = capsys.readouterr().out

    assert "File transfer service is disabled" in output


async def test_file_console_sendfile(
    file_nodes,
    tmp_path,
    capsys,
):
    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    console = NodeConsole(nodes[0])

    content = b"SPRINT7_CONSOLE_FILE" * 100

    source = tmp_path / "console test.bin"

    source.write_bytes(content)

    capsys.readouterr()

    await console.execute(
        f'sendfile {tunnel.tunnel_id.hex()} '
        f'"{source.as_posix()}"'
    )

    result = json.loads(
        capsys.readouterr().out
    )

    assert result["successful"] is True

    assert result["file_size"] == len(content)

    assert result["sha256"] == (
        hashlib.sha256(content).hexdigest()
    )

    assert len(nodes[4].get_received_files()) == 1


async def test_file_console_sendfileto(
    file_nodes,
    tmp_path,
    capsys,
):
    nodes = file_nodes

    await create_file_tunnel(nodes)

    console = NodeConsole(nodes[0])

    source = tmp_path / "send_to.bin"

    source.write_bytes(b"file to NodeID")

    capsys.readouterr()

    await console.execute(
        f'sendfileto {nodes[4].identity.node_id.hex()} '
        f'"{source.as_posix()}"'
    )

    result = json.loads(
        capsys.readouterr().out
    )

    assert result["successful"] is True

    assert len(nodes[4].get_received_files()) == 1


async def test_file_console_sendfilealias(
    file_nodes,
    tmp_path,
    capsys,
    monkeypatch,
):
    nodes = file_nodes

    await create_file_tunnel(nodes)

    console = NodeConsole(nodes[0])

    alias_lookup = AsyncMock(
        return_value=[
            SimpleNamespace(
                node_id=nodes[4].identity.node_id
            )
        ]
    )

    monkeypatch.setattr(
        nodes[0],
        "lookup_alias",
        alias_lookup,
    )

    source = tmp_path / "alias_file.bin"

    source.write_bytes(b"file by alias")

    capsys.readouterr()

    await console.execute(
        f'sendfilealias receiver '
        f'"{source.as_posix()}"'
    )

    result = json.loads(
        capsys.readouterr().out
    )

    alias_lookup.assert_awaited_once_with("receiver")

    assert result["successful"] is True

    assert len(nodes[4].get_received_files()) == 1


async def test_file_console_diagnostics(
    file_nodes,
    tmp_path,
    capsys,
):
    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    sender = NodeConsole(nodes[0])
    receiver = NodeConsole(nodes[4])

    source = tmp_path / "diagnostic.bin"

    content = b"SPRINT7_DIAGNOSTIC" * 4000

    source.write_bytes(content)

    expected_hash = hashlib.sha256(
        content
    ).hexdigest()

    capsys.readouterr()

    await sender.execute(
        f'filetest {tunnel.tunnel_id.hex()} '
        f'"{source.as_posix()}" request_send_01'
    )

    result = parse_diagnostic(
        capsys.readouterr().out,
        "filetest",
    )

    assert result["schema_version"] == 1

    assert result["request_id"] == "request_send_01"

    assert result["successful"] is True

    assert result["sha256"] == expected_hash

    assert result["file_size"] == len(content)

    assert result["duration_ms"] > 0

    assert result["goodput_mbps"] > 0

    assert result["acknowledged_chunks"] == (
        result["chunk_count"]
    )

    transfer_id = result["transfer_id"]

    await receiver.execute(
        f"filecheck "
        f"{nodes[0].identity.node_id.hex()} "
        f"{transfer_id} request_check_01"
    )

    checked = parse_diagnostic(
        capsys.readouterr().out,
        "filecheck",
    )

    assert checked["request_id"] == "request_check_01"

    assert checked["successful"] is True

    assert checked["found"] is True

    assert checked["transfer_id"] == transfer_id

    assert checked["sha256"] == expected_hash

    assert checked["file_size"] == len(content)


async def test_file_console_missing_transfer(
    file_nodes,
    capsys,
):
    nodes = file_nodes

    console = NodeConsole(nodes[4])

    transfer_id = "00" * 16

    await console.execute(
        f"filecheck "
        f"{nodes[0].identity.node_id.hex()} "
        f"{transfer_id} missing_01"
    )

    result = parse_diagnostic(
        capsys.readouterr().out,
        "filecheck",
    )

    assert result["found"] is False

    assert result["successful"] is False


async def test_file_console_missing_source(
    file_nodes,
    tmp_path,
    capsys,
):
    nodes = file_nodes

    tunnel = await create_file_tunnel(nodes)

    console = NodeConsole(nodes[0])

    missing = tmp_path / "missing.bin"

    capsys.readouterr()

    await console.execute(
        f'filetest {tunnel.tunnel_id.hex()} '
        f'"{missing.as_posix()}" missing_source'
    )

    result = parse_diagnostic(
        capsys.readouterr().out,
        "filetest",
    )

    assert result["successful"] is False

    assert "error_type" in result

    assert nodes[4].get_received_files() == []