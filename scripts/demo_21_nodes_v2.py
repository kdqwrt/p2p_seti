
from __future__ import annotations

import asyncio
import json
import logging
import secrets
import subprocess
import socket
import sys
import tempfile
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from p2p.config import NodeConfig
from p2p.node.node import Node
from p2p.dht.records import create_node_record, node_record_key
from p2p.dht.messages import encode_store_request
from p2p.protocol.messages import decode_error
from p2p.protocol.constants import MessageType
from p2p.protocol.frame import Frame
from p2p.transport.connection import send_request

BACKBONE_COUNT = 21
DEMO_K = 32  # Explicit demonstration setting: each relay can retain all 20 peers.
TARGET_NUMBERS = tuple(range(5, 15))  # 10 targets; indexes are human-readable, 1..21
OUT_PATH = ROOT / "experiments" / "results" / "demo_21_nodes.json"


def unused_ports(count: int) -> list[int]:
    """Ask the OS for distinct ephemeral ports; close reservations before Node.start."""
    sockets: list[socket.socket] = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
        return [s.getsockname()[1] for s in sockets]
    finally:
        for sock in sockets:
            sock.close()


def config_for(base: NodeConfig, root: Path, name: str, port: int) -> NodeConfig:
    return replace(
        base,
        node_state_dir=str(root / name),
        log_file=str(root / f"{name}.log"),
        listen_host="127.0.0.1",
        listen_port=port,
        bootstrap_peers=[],
        k_bucket_size=max(base.k_bucket_size, DEMO_K),
        transport_mode="tcp",
        tls_peers=[],
    )


async def link(a: Node, b: Node) -> None:
    """A learns B from an actual RPC exchange."""
    await a.ping(
        b.local_contact.host,
        b.local_contact.port,
        expected_node_id=b.identity.node_id,
    )


def metrics(result) -> dict:
    return {
        "found": bool(result.found),
        "rpc_count": result.rpc_count,
        "iterations": result.iterations,
        "timeouts": result.timeouts,
        "duration_ms": round(result.duration_ms, 3),
        "verification_count": result.verification_count,
        "verification_failures": result.verification_failures,
        "failed_contacts": list(result.failed_contacts or []),
        "verification_duration_ms": result.verification_duration_ms,
        "trace": [
            {
                "iteration": item.iteration,
                "peer_node_id": item.peer_node_id,
                "status": item.status,
                "returned_contacts": item.returned_contacts,
                "duration_ms": item.duration_ms,
            }
            for item in (result.trace or [])
        ],
    }


async def fresh_lookup(
    base: NodeConfig,
    root: Path,
    name: str,
    bootstrap: Node,
    target: Node,
    port: int,
) -> tuple[dict, Node]:

    seeker = Node(config_for(base, root, name, port))
    before = seeker.routing_table.size()
    initially_knows_target = (
        seeker.routing_table.get_contact(target.identity.node_id) is not None
    )
    await seeker.start()
    try:
        await link(seeker, bootstrap)
        after = seeker.routing_table.size()
        bootstrap_only = (
            after == 1
            and seeker.routing_table.get_contact(bootstrap.identity.node_id)
            is not None
        )
        if before != 0 or initially_knows_target or not bootstrap_only:
            raise AssertionError(
                f"Fresh seeker leaked contacts: before={before}, after={after}, "
                f"knows_target={initially_knows_target}"
            )
        result = await seeker.lookup_node(
            target.identity.node_id, collect_trace=True
        )
        item = {
            "seeker_node_id": seeker.identity.node_id.hex(),
            "bootstrap_node_id": bootstrap.identity.node_id.hex(),
            "target_node_id": target.identity.node_id.hex(),
            "contacts_before_bootstrap": before,
            "contacts_after_bootstrap": after,
            "target_known_before_lookup": initially_knows_target,
            "lookup": metrics(result),
        }
        print(
            f"    {name}: found={result.found} rpc={result.rpc_count} "
            f"iterations={result.iterations} timeouts={result.timeouts} "
            f"duration={result.duration_ms:.2f}ms"
        )
        return item, seeker
    except BaseException:
        await seeker.stop()
        raise


async def main() -> int:
    logging.basicConfig(level=logging.ERROR)
    base = NodeConfig.from_file(ROOT / "configs" / "node1.json")
    result_data = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "backbone_required": BACKBONE_COUNT,
        "routing_k_demo": max(base.k_bucket_size, DEMO_K),
        "routing_k_original": base.k_bucket_size,
        "target_numbers": list(TARGET_NUMBERS),
        "steps": {},
    }
    started: list[Node] = []
    probe_nodes: list[Node] = []

    with tempfile.TemporaryDirectory(prefix="p2p-demo-21-") as temp:
        root = Path(temp)
        ports = unused_ports(BACKBONE_COUNT + len(TARGET_NUMBERS) + 1)
        nodes = [
            Node(config_for(base, root, f"node-{i + 1:02d}", ports[i]))
            for i in range(BACKBONE_COUNT)
        ]
        try:
            print("\n[1] STARTING 21 REAL P2P NODES")
            print(f"  demo routing k={max(base.k_bucket_size, DEMO_K)} (config default k={base.k_bucket_size})")
            for i, node in enumerate(nodes, 1):
                await node.start()
                started.append(node)
                print(
                    f"  node-{i:02d}: port={node.local_contact.port} "
                    f"id={node.identity.node_id.hex()[:16]}"
                )
            if len(started) != BACKBONE_COUNT:
                raise AssertionError("Not all 21 backbone nodes started")
            if len({n.identity.node_id for n in nodes}) != BACKBONE_COUNT:
                raise AssertionError("Duplicate identities")
            if len({n.local_contact.port for n in nodes}) != BACKBONE_COUNT:
                raise AssertionError("Duplicate ports")

            print("\n[2] BUILDING NETWORK TOPOLOGY")

            # Chain connects all 21 nodes; relays node-02/node-03 know
            # the other peers from REAL PING RPCs. The bootstrap node-01
            # only knows the two relays and its ring neighbour, not targets.
            # k>=21 is intentionally chosen for the demonstration, so each
            # relay can keep all 20 remote contacts. It is NOT a scalability
            # benchmark of a sparse Kademlia routing table.
            # This provides two independent paths without preloading
            # any target Contact into a fresh seeker.
            for i in range(BACKBONE_COUNT - 1):
                await link(nodes[i], nodes[i + 1])

            # Two independent well-connected intermediate nodes.
            for peer_index in range(3, BACKBONE_COUNT):
                await link(nodes[1], nodes[peer_index])
                await link(nodes[2], nodes[peer_index])

            # Both relays explicitly know each other and node-01 knows both.
            await link(nodes[0], nodes[1])
            await link(nodes[0], nodes[2])

            target_ids = {
                nodes[number - 1].identity.node_id
                for number in TARGET_NUMBERS
            }
            seed_has_targets = [
                node_id.hex() for node_id in target_ids
                if nodes[0].routing_table.get_contact(node_id) is not None
            ]
            if seed_has_targets:
                raise AssertionError(
                    "Bootstrap node unexpectedly knows the target(s): "
                    + ", ".join(seed_has_targets)
                )
            relay_coverage = {
                f"node-{i + 1:02d}": sum(
                    nodes[i].routing_table.get_contact(node_id) is not None
                    for node_id in target_ids
                )
                for i in (1, 2)
            }
            print(
                "  bootstrap directly knows 0/10 targets; "
                f"relay target coverage={relay_coverage}"
            )
            if min(relay_coverage.values()) < len(target_ids):
                raise AssertionError(
                    "Relays did not learn all targets even with demo k=32; "
                    "inspect PING verification and routing logs"
                )

            sizes = [n.routing_table.size() for n in nodes]
            print(
                f"  active={len(started)}; routing tables: "
                f"min={min(sizes)}, avg={sum(sizes)/len(sizes):.2f}, max={max(sizes)}"
            )
            result_data["steps"]["backbone"] = {
                "running": len(started),
                "unique_node_ids": len({n.identity.node_id for n in nodes}),
                "unique_ports": len({n.local_contact.port for n in nodes}),
                "routing_sizes": sizes,
                "routing_min": min(sizes),
                "routing_avg": round(sum(sizes)/len(sizes), 3),
                "routing_max": max(sizes),
                "bootstrap_knows_targets": seed_has_targets,
                "relay_target_coverage": relay_coverage,
                "nodes": [
                    {
                        "number": i + 1,
                        "node_id": n.identity.node_id.hex(),
                        "port": n.local_contact.port,
                        "routing_contacts": n.routing_table.size(),
                    }
                    for i, n in enumerate(nodes)
                ],
            }

            print("\n[3] TEN TARGET LOOKUPS; FRESH SEEKER FOR EACH TARGET")
            print("  Probe nodes remain online until the experiment ends,")
            print("  preventing stale contacts from accumulating between searches.")
            searches = []
            for index, target_number in enumerate(TARGET_NUMBERS):
                item, probe = await fresh_lookup(
                    base=base,
                    root=root,
                    name=f"seeker-{index + 1:02d}",
                    bootstrap=nodes[0],
                    target=nodes[target_number - 1],
                    port=ports[BACKBONE_COUNT + index],
                )
                probe_nodes.append(probe)
                item["target_number"] = target_number
                searches.append(item)
            result_data["steps"]["searches"] = searches
            successes = sum(bool(s["lookup"]["found"]) for s in searches)
            multi_rpc = sum(s["lookup"]["rpc_count"] > 1 for s in searches)
            print(f"  found={successes}/{len(searches)}; >1 RPC={multi_rpc}/{len(searches)}")
            for entry in searches:
                if not entry["lookup"]["found"]:
                    lookup = entry["lookup"]
                    print(
                        "  [FAIL] target=node-%02d rpc=%d timeouts=%d "
                        "verification_failures=%d"
                        % (
                            entry["target_number"],
                            lookup["rpc_count"],
                            lookup["timeouts"],
                            lookup["verification_failures"],
                        )
                    )

            print("\n[4] DHT: SIGNED RECORD, REPLICATION, ROLLBACK")
            publisher = nodes[14]  # node-15 owns the signing key
            address = f"{publisher.local_contact.host}:{publisher.local_contact.port}"
            old_record = create_node_record(
                identity=publisher.identity,
                addresses=[address],
                sequence_number=1,
                ttl_seconds=300,
            )
            key = node_record_key(old_record.node_id)
            first_publication = await publisher.publish_record(old_record)
            print(
                f"  publish v1: confirmed={first_publication.confirmed} "
                f"required={first_publication.required} "
                f"successful={first_publication.successful}"
            )
            if not first_publication.successful:
                raise AssertionError("DHT publication v1 did not reach the required replicas")

            new_record = create_node_record(
                identity=publisher.identity,
                addresses=[address],
                sequence_number=2,
                ttl_seconds=300,
            )
            second_publication = await publisher.publish_record(new_record)
            print(
                f"  publish v2: confirmed={second_publication.confirmed} "
                f"required={second_publication.required} "
                f"successful={second_publication.successful}"
            )
            if not second_publication.successful:
                raise AssertionError("DHT publication v2 did not reach the required replicas")

            # The reader is a different node and obtains the data through DHT.
            reader = nodes[3]  # node-04
            fetched = await reader.lookup_value(key)
            read_ok = fetched is not None and fetched.sequence_number == 2
            print(f"  FIND_VALUE from node-04: newest version found={read_ok}")
            if not read_ok:
                raise AssertionError("Remote DHT lookup did not return v2")

            # Try to send v1 to one of the confirmed v2 replicas via real STORE RPC.
            replicas = set(second_publication.confirmed_nodes)
            replica = next(
                (node for node in nodes
                 if node.identity.node_id in replicas),
                None,
            )
            if replica is None:
                raise AssertionError("No confirmed replica belongs to the backbone")
            # Send the old record through a real STORE RPC, then examine the
            # exact structured error code. A generic ERROR is NOT sufficient.
            rollback_request = Frame(
                version=publisher.config.protocol_version,
                message_type=MessageType.STORE_REQUEST,
                flags=0,
                request_id=secrets.token_bytes(16),
                payload=encode_store_request(key, old_record),
            )
            rollback_response = await send_request(
                host=replica.local_contact.host,
                port=replica.local_contact.port,
                frame=rollback_request,
                connect_timeout=publisher.config.connect_timeout,
                response_timeout=publisher.config.ping_timeout,
                protocol_version=publisher.config.protocol_version,
                max_frame_payload=publisher.config.max_frame_payload,
                local_node_label=publisher.local_node_label,
            )
            if rollback_response.request_id != rollback_request.request_id:
                raise AssertionError("Rollback RPC request_id mismatch")
            rollback_error = (
                decode_error(rollback_response.payload)
                if rollback_response.message_type == MessageType.ERROR
                else None
            )
            rollback_code = (
                rollback_error["code"] if rollback_error is not None else None
            )
            rejected = rollback_code == "ROLLBACK"
            latest_on_replica = await replica.dht_storage.get(key)
            latest_preserved = (
                latest_on_replica is not None
                and latest_on_replica.sequence_number == 2
            )
            print(
                f"  stale v1 STORE response={rollback_code}; "
                f"rejected={rejected}; replica preserved v2={latest_preserved}"
            )
            if not rejected or not latest_preserved:
                raise AssertionError("DHT rollback protection was not confirmed")

            result_data["steps"]["dht"] = {
                "publisher_node": 15,
                "reader_node": 4,
                "key": key.hex(),
                "publish_v1": {
                    "confirmed": first_publication.confirmed,
                    "required": first_publication.required,
                    "successful": first_publication.successful,
                },
                "publish_v2": {
                    "confirmed": second_publication.confirmed,
                    "required": second_publication.required,
                    "successful": second_publication.successful,
                    "confirmed_node_ids": [
                        node_id.hex() for node_id in second_publication.confirmed_nodes
                    ],
                },
                "reader_found_v2": read_ok,
                "rollback_error_code": rollback_code,
                "rollback_rejected": rejected,
                "latest_preserved": latest_preserved,
            }

            print("\n[5] BOOTSTRAP NODE-01 FAILURE")
            await nodes[0].stop()
            started.remove(nodes[0])
            unavailable = False
            try:
                await link(nodes[2], nodes[0])
            except (OSError, ConnectionError, TimeoutError):
                unavailable = True
            print(f"  stopped node-01; actually unreachable={unavailable}")
            if not unavailable:
                raise AssertionError("Stopped bootstrap still responds")

            # Fresh identity after failure; alternate seed node-03.
            recovery, recovery_probe = await fresh_lookup(
                base=base,
                root=root,
                name="seeker-after-failure",
                bootstrap=nodes[2],
                target=nodes[13],
                port=ports[-1],
            )
            probe_nodes.append(recovery_probe)
            result_data["steps"]["bootstrap_failure"] = {
                "bootstrap_unreachable": unavailable,
                "remaining_backbone_nodes": len(started),
                "alternate_seed_number": 3,
                "target_number": 14,
                "recovery": recovery,
            }

            final_ok = (
                successes == len(searches)
                and recovery["lookup"]["found"]
                and unavailable
                and read_ok and rejected and latest_preserved
            )
            result_data["success"] = bool(final_ok)
            print("\nFINAL:", "PASSED" if final_ok else "FAILED")
            return 0 if final_ok else 1
        except Exception as exc:
            result_data["success"] = False
            result_data["error"] = f"{type(exc).__name__}: {exc}"
            print(f"[FAIL] {type(exc).__name__}: {exc}")
            return 1
        finally:
            for node in reversed(probe_nodes):
                try:
                    await node.stop()
                except Exception:
                    logging.exception("Could not stop probe node")
            for node in reversed(started):
                try:
                    await node.stop()
                except Exception:
                    logging.exception("Could not stop node")
            OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
            OUT_PATH.write_text(
                json.dumps(result_data, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            print(f"Result JSON: {OUT_PATH}")


def run_tls_integration_demo() -> int:
    """Independent end-to-end TLS test; not a claim that all 21 nodes use TLS."""
    test_path = ROOT / "tests" / "integration" / "test_send_ping_cli.py"
    if not test_path.is_file():
        print(f"[FAIL] TLS integration test not found: {test_path}")
        return 1
    print("\n[6] TLS: REAL CLI INTEGRATION TESTS")
    print("  Running positive TCP/TLS scenarios and negative NodeID check")
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", str(test_path)],
        cwd=ROOT,
        check=False,
    )
    tls_ok = proc.returncode == 0
    print(f"  TLS integration: {'PASSED' if tls_ok else 'FAILED'}")
    # Update final report to distinguish the 21-node TCP demo from TLS tests.
    if OUT_PATH.is_file():
        data = json.loads(OUT_PATH.read_text(encoding="utf-8"))
        data.setdefault("steps", {})["tls_independent_integration"] = {
            "test_file": str(test_path.relative_to(ROOT)),
            "success": tls_ok,
            "note": "TLS verified in separate CLI integration tests; backbone uses TCP",
        }
        data["success"] = bool(data.get("success") and tls_ok)
        OUT_PATH.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0 if tls_ok else 1


if __name__ == "__main__":
    network_exit = asyncio.run(main())
    if network_exit != 0:
        print("TLS stage skipped because network/DHT stage failed")
        raise SystemExit(network_exit)
    tls_exit = run_tls_integration_demo()
    print("\nFINAL ALL STAGES:", "PASSED" if tls_exit == 0 else "FAILED")
    raise SystemExit(tls_exit)
