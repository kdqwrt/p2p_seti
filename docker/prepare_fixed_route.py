"""Prepare public contacts for the Sprint 7 fixed-route test."""

from __future__ import annotations

import hashlib
import json
import subprocess

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

TESTBED = ROOT / "docker" / "sprint7"

MANIFEST = TESTBED / "manifest.json"

OUTPUT = TESTBED / "fixed_route.json"

ROUTE_INDEXES = (1, 6, 11, 16, 21)


PUBLIC_CONTACT_CODE = """
import json

from pathlib import Path
from p2p.identity.identity import load_or_create_identity

state_dir = Path("/runtime/state")

key_path = state_dir / "identity_ed25519.key"

if not key_path.is_file():
    raise RuntimeError("Existing identity is required")

identity = load_or_create_identity(state_dir)

print(json.dumps({
    "node_id": identity.node_id.hex(),
    "identity_algorithm": "ed25519",
    "identity_public_key": identity.public_key.hex(),
}))
"""


def main() -> None:

    manifest = json.loads(
        MANIFEST.read_text(encoding="utf-8-sig")
    )

    nodes = {
        node["index"]: node
        for node in manifest["nodes"]
    }

    contacts = []

    for index in ROUTE_INDEXES:

        node = nodes[index]

        result = subprocess.run(
            [
                "docker",
                "exec",
                f"p2p-sprint7-{node['name']}",
                "python",
                "-c",
                PUBLIC_CONTACT_CODE,
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
            check=True,
        )

        public = json.loads(
            result.stdout.strip()
        )

        public_key = bytes.fromhex(
            public["identity_public_key"]
        )

        if len(public_key) != 32:
            raise RuntimeError(
                "Invalid public key length"
            )

        expected_id = hashlib.sha256(
            public_key
        ).hexdigest()

        if (
            expected_id != public["node_id"]
            or expected_id != node["node_id"]
        ):

            raise RuntimeError(
                f"Identity mismatch: {node['name']}"
            )

        contacts.append({
            "node_id": public["node_id"],
            "identity_algorithm": "ed25519",
            "identity_public_key": (
                public["identity_public_key"]
            ),
            "host": node["ip"],
            "port": node["port"],
        })

        print(
            f"{node['name']}: public contact OK"
        )

    if len({
        contact["node_id"]
        for contact in contacts
    }) != len(contacts):

        raise RuntimeError("Duplicate NodeID")

    report = {
        "schema_version": 1,
        "route_indexes": list(ROUTE_INDEXES),
        "relay_count": len(contacts) - 2,
        "hop_count": len(contacts) - 1,
        "contacts": contacts,
    }

    OUTPUT.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ) + "\n",
        encoding="utf-8",
    )

    print("\nFIXED ROUTE PREPARATION")

    print("Contacts:", len(contacts))
    print("Relays:", len(contacts) - 2)
    print("Hops:", len(contacts) - 1)
    print("Saved:", OUTPUT)
    print("Passed: True")


if __name__ == "__main__":
    main()