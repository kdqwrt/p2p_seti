"""Check programmatic access to the running node console."""

from __future__ import annotations

import json
import time
import uuid

import docker


CONTAINER = "p2p-sprint7-node01"

TIMEOUT = 15


def main():

    client = docker.from_env()

    connection = None

    try:

        container = client.containers.get(
            CONTAINER
        )

        assert container.status == "running"

        config = container.attrs["Config"]

        assert config["OpenStdin"] is True

        assert config["StdinOnce"] is False

        assert config["Tty"] is True

        request_id = (
            "attach_probe_"
            + uuid.uuid4().hex[:12]
        )

        connection = client.api.attach_socket(
            container.id,
            params={
                "stdin": 1,
                "stdout": 0,
                "stderr": 0,
                "stream": 1,
                "logs": 0,
            },
        )

        command = (
            f"buckets {request_id}\n"
        ).encode("utf-8")

        if hasattr(connection, "sendall"):

            connection.sendall(command)

        elif hasattr(connection, "write"):

            connection.write(command)

            if hasattr(connection, "flush"):

                connection.flush()

        else:

            raise RuntimeError(
                "Unsupported attachment socket"
            )

        print("Command sent")

        started = time.monotonic()

        while time.monotonic() - started < TIMEOUT:

            raw = container.logs(
                tail=100
            ).decode(
                "utf-8",
                errors="replace",
            )

            for line in raw.splitlines():

                if "DIAGNOSTIC_JSON " not in line:

                    continue

                payload = line.split(
                    "DIAGNOSTIC_JSON ",
                    1,
                )[1]

                try:

                    data = json.loads(payload)

                except json.JSONDecodeError:

                    continue

                if data.get("request_id") != request_id:

                    continue

                if data.get("command") != "buckets":

                    continue

                if data.get("ok") is False:

                    raise RuntimeError(
                        "Diagnostic command failed"
                    )

                print("Response received")

                print("RequestID:", request_id)

                print("Command:", data["command"])

                print("Console automation: OK")

                return 0

            time.sleep(0.25)

        raise TimeoutError(
            "Console response not received"
        )

    finally:

        if connection is not None:

            connection.close()

        client.close()


if __name__ == "__main__":

    raise SystemExit(main())