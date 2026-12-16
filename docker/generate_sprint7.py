"""Sprint 7: prepare a reproducible 21-node Docker testbed."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "docker" / "sprint7"

CONFIG_DIR = OUTPUT / "configs"

BASE_CONFIG = ROOT / "configs" / "sprint7" / "node1.json"

IMAGE = "p2p-seti:sprint7"

PROJECT = "p2p-sprint7"

NETWORK = "p2p-sprint7-net"

NODE_COUNT = 21

PORT = 9100

SUBNET = "10.77.0.0/16"

GATEWAY = "10.77.0.1"


def run_docker(*args: str) -> str:
    """Execute Docker without invoking a shell."""

    result = subprocess.run(
        ["docker", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=True,
    )

    return result.stdout.strip()


def write_json(path: Path, data) -> None:

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    path.write_text(
        json.dumps(
            data,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ) + "\n",
        encoding="utf-8",
    )


def node_name(index: int) -> str:

    return f"node{index:02d}"


def node_ip(index: int) -> str:

    group = (index - 1) // 7 + 1

    host = (index - 1) % 7 + 11

    return f"10.77.{group}.{host}"


def volume_name(index: int) -> str:

    return f"{PROJECT}-{node_name(index)}-runtime"


def check_environment() -> str:

    os_type = run_docker(
        "info",
        "--format",
        "{{.OSType}}",
    )

    if os_type != "linux":

        raise RuntimeError(
            "Linux Docker Engine is required"
        )

    running = run_docker(
        "ps",
        "-q",
        "--filter",
        f"label=com.docker.compose.project={PROJECT}",
    )

    if running:

        raise RuntimeError(
            "Stop the existing Sprint 7 testbed first"
        )

    image_id = run_docker(
        "image",
        "inspect",
        IMAGE,
        "--format",
        "{{.Id}}",
    )

    return image_id


def prepare_identity(index: int) -> dict:
    """Generate an identity inside a dedicated Docker volume."""

    name = node_name(index)

    volume = volume_name(index)

    run_docker(
        "volume",
        "create",
        "--label",
        f"p2p.testbed={PROJECT}",
        volume,
    )

    code = (
        "from p2p.identity.identity import "
        "load_or_create_identity; "
        "identity = load_or_create_identity("
        "'/runtime/state'); "
        "print(identity.node_id.hex())"
    )

    node_id = run_docker(
        "run",
        "--rm",
        "--network",
        "none",
        "--mount",
        f"type=volume,source={volume},target=/runtime",
        "--entrypoint",
        "python",
        IMAGE,
        "-c",
        code,
    )

    if not re.fullmatch(
        r"[0-9a-f]{64}",
        node_id,
    ):

        raise RuntimeError(
            f"Invalid public NodeID for {name}"
        )

    print(
        f"{name}: identity ready, "
        f"IP={node_ip(index)}, "
        f"NodeID={node_id[:16]}..."
    )

    return {
        "index": index,
        "name": name,
        "ip": node_ip(index),
        "port": PORT,
        "node_id": node_id,
        "volume": volume,
    }


def bootstrap_peers(
    node: dict,
    nodes: list[dict],
) -> list[dict]:

    index = node["index"]

    if index == 1:

        return []

    previous = nodes[index - 2]

    return [{
        "host": previous["ip"],
        "port": previous["port"],
        "node_id": previous["node_id"],
    }]


def build_config(
    base: dict,
    node: dict,
    nodes: list[dict],
    strategy: str,
    diversity: str,
) -> dict:

    config = dict(base)

    config.update({
        "listen_host": node["ip"],

        "listen_port": PORT,

        "node_state_dir": "/runtime/state",

        "log_file": "/runtime/node.log",

        "log_level": "INFO",

        "bootstrap_peers": bootstrap_peers(
            node,
            nodes,
        ),

        "node_id_bits": 256,

        "k_bucket_size": 4,

        "alpha": 3,

        "transport_mode": "ake",

        "tls_peers": [],

        "tunnel_relay_count": 3,

        "tunnel_max_hops": 8,

        "file_transfer_enabled": True,

        "relay_selection_strategy": strategy,

        "relay_profile_ema_alpha": 0.2,

        "relay_profile_max_entries": 4096,

        "relay_profile_ttl_seconds": 3600,

        "relay_diversity_mode": diversity,
    })

    return config


def build_compose(nodes: list[dict]) -> dict:

    services = {}

    volumes = {}

    for node in nodes:

        name = node["name"]

        volumes[name] = {
            "external": True,
            "name": node["volume"],
        }

        services[name] = {
            "image": IMAGE,

            "container_name": f"{PROJECT}-{name}",

            "hostname": name,

            "init": True,

            "stdin_open": True,

            "tty": True,

            "command": [
                "--config",
                "/runtime/config/node.json",
                "--interactive",
            ],

            "cap_add": [
                "NET_ADMIN",
            ],

            "security_opt": [
                "no-new-privileges:true",
            ],

            "volumes": [
                f"{name}:/runtime",

                (
                    f"./configs/{name}.json:"
                    "/runtime/config/node.json:ro"
                ),
            ],

            "networks": {
                "underlay": {
                    "ipv4_address": node["ip"],
                },
            },

            "restart": "no",

            "stop_grace_period": "30s",
        }

    return {
        "name": PROJECT,

        "services": services,

        "networks": {
            "underlay": {
                "name": NETWORK,
                "driver": "bridge",
                "internal": True,
                "enable_ipv6": False,

                "ipam": {
                    "config": [{
                        "subnet": SUBNET,
                        "gateway": GATEWAY,
                    }],
                },
            },
        },

        "volumes": volumes,
    }


def main() -> None:

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--strategy",
        choices=("random", "rated"),
        default="random",
    )

    parser.add_argument(
        "--diversity",
        choices=("off", "prefer", "strict"),
        default="off",
    )

    args = parser.parse_args()

    image_id = check_environment()

    base = json.loads(
        BASE_CONFIG.read_text(
            encoding="utf-8-sig"
        )
    )

    OUTPUT.mkdir(
        parents=True,
        exist_ok=True,
    )

    print("Preparing identities...")

    nodes = [
        prepare_identity(index)

        for index in range(
            1,
            NODE_COUNT + 1,
        )
    ]

    identities = {
        node["node_id"]

        for node in nodes
    }

    if len(identities) != NODE_COUNT:

        raise RuntimeError(
            "Duplicate node identities detected"
        )

    config_hashes = {}

    for node in nodes:

        config = build_config(
            base,
            node,
            nodes,
            args.strategy,
            args.diversity,
        )

        path = CONFIG_DIR / (
            f"{node['name']}.json"
        )

        write_json(
            path,
            config,
        )

        config_hashes[node["name"]] = (
            hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
        )

    compose = build_compose(nodes)

    compose_path = OUTPUT / "compose.json"

    write_json(
        compose_path,
        compose,
    )

    manifest = {
        "schema_version": 1,

        "project": PROJECT,

        "image": IMAGE,

        "image_id": image_id,

        "node_count": NODE_COUNT,

        "unique_node_ids": len(identities),

        "port": PORT,

        "network": NETWORK,

        "subnet": SUBNET,

        "gateway": GATEWAY,

        "bootstrap_topology": "chain",

        "relay_selection_strategy": args.strategy,

        "relay_diversity_mode": args.diversity,

        "config_sha256": config_hashes,

        "nodes": nodes,
    }

    write_json(
        OUTPUT / "manifest.json",
        manifest,
    )

    run_docker(
        "compose",
        "-f",
        str(compose_path),
        "config",
        "--quiet",
    )

    print("\nSPRINT7 DOCKER TESTBED")

    print("Nodes:", NODE_COUNT)

    print(
        "Unique NodeIDs:",
        len(identities),
    )

    print("Strategy:", args.strategy)

    print("Diversity:", args.diversity)

    print("Compose:", compose_path)

    print("Compose validation: OK")

    print("Preparation: OK")


if __name__ == "__main__":

    try:

        main()

    except subprocess.CalledProcessError as exc:

        print(
            "Docker command failed:",
            exc.returncode,
        )

        print(exc.stderr)

        raise SystemExit(1) from exc