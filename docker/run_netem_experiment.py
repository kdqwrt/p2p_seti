from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import statistics
import subprocess
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

import docker


ROOT = Path(__file__).resolve().parents[1]

RESULTS_ROOT = (
    ROOT / "experiments" / "results"
    / "sprint7" / "docker" / "netem" / "series"
)

MANIFEST_PATH = (
    ROOT / "docker" / "sprint7" / "manifest.json"
)

ROUTE_PATH = (
    ROOT / "docker" / "sprint7" / "fixed_route.json"
)

CONFIG_DIR = ROOT / "docker" / "sprint7" / "netem"

NETEM_SCRIPT = ROOT / "docker" / "netem_sprint7.py"

LOCAL_FILE = ROOT / "docker" / "sprint7" / "test_file.bin"

REMOTE_FILE = "/runtime/test_file.bin"

REMOTE_ROUTE = "/runtime/fixed_route.json"

SOURCE = "p2p-sprint7-node01"

DESTINATION = "p2p-sprint7-node21"

CONFIGURATIONS = (
    "baseline",
    "delay_20",
    "delay_50",
    "delay_100",
    "loss_1",
    "loss_3",
    "loss_5",
)

BUILD_TIMEOUT = 60

FILE_TIMEOUT = 180

COMMAND_TIMEOUT = 30

POLL_INTERVAL = 0.25


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def write_json(path, data):

    path.write_text(
        json.dumps(
            data,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )


def file_sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def remote_sha256(container, path):

    result = container.exec_run([
        "sha256sum",
        path,
    ])

    if result.exit_code != 0:

        raise RuntimeError(
            f"SHA256 check failed: {path}"
        )

    digest = result.output.decode().split()[0]

    if not re.fullmatch(
        r"[0-9a-f]{64}",
        digest,
    ):

        raise RuntimeError(
            "Invalid SHA256 output"
        )

    return digest


def run_netem(action, config):

    result = subprocess.run(
        [
            sys.executable,
            str(NETEM_SCRIPT),
            action,
            config,
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=False,
    )

    if result.returncode != 0:

        raise RuntimeError(
            f"Netem {action} {config} failed\n"
            f"{result.stdout}\n"
            f"{result.stderr}"
        )

    return result.stdout


class Console:

    def __init__(self, client, container):

        self.container = container

        self.connection = client.api.attach_socket(
            container.id,
            params={
                "stdin": 1,
                "stdout": 0,
                "stderr": 0,
                "stream": 1,
                "logs": 0,
            },
        )

    def logs(self):

        return self.container.logs(
            stdout=True,
            stderr=True,
        )

    def send(self, command):

        offset = len(self.logs())

        payload = (
            command + "\n"
        ).encode("utf-8")

        if hasattr(self.connection, "sendall"):

            self.connection.sendall(payload)

        elif hasattr(self.connection, "write"):

            self.connection.write(payload)

            if hasattr(self.connection, "flush"):

                self.connection.flush()

        else:

            raise RuntimeError(
                "Unsupported attachment socket"
            )

        return offset

    def read_since(self, offset):

        raw = self.logs()

        if len(raw) < offset:

            raise RuntimeError(
                "Container log was truncated"
            )

        return raw[offset:].decode(
            "utf-8",
            errors="replace",
        )

    def wait_marker(
            self,
            offset,
            request_id,
            timeout,
    ):

        started = time.monotonic()

        while time.monotonic() - started < timeout:

            output = self.read_since(offset)

            for line in output.splitlines():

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

                if (
                    data.get("command") == "buckets"
                    and data.get("request_id") == request_id
                ):

                    if data.get("ok") is False:

                        raise RuntimeError(
                            "Console marker failed"
                        )

                    # Exclude marker diagnostics from
                    # the original command output.

                    marker_position = output.find(line)

                    return output[:marker_position]

            time.sleep(POLL_INTERVAL)

        raise TimeoutError(
            f"Console marker timeout: {request_id}"
        )

    def execute(self, command, timeout):

        request_id = (
            "sync_" + uuid.uuid4().hex[:16]
        )

        offset = self.send(command)

        self.send(
            f"buckets {request_id}"
        )

        return self.wait_marker(
            offset,
            request_id,
            timeout,
        )

    def close(self):

        self.connection.close()




def parse_number(pattern, output):

    match = re.search(
        pattern,
        output,
        re.MULTILINE,
    )

    if match is None:

        raise ValueError(
            f"Metric not found: {pattern}"
        )

    return float(match.group(1))


def parse_build(output):

    if "Fixed secure tunnel established" not in output:

        raise RuntimeError(
            "Fixed tunnel was not established"
        )

    match = re.search(
        r"(?m)^TunnelID:\s*([0-9a-f]{32})\s*$",
        output,
    )

    if match is None:

        raise RuntimeError(
            "TunnelID not found"
        )

    if not re.search(
        r"(?m)^State:\s*ACTIVE\s*$",
        output,
    ):

        raise RuntimeError(
            "Tunnel is not active"
        )

    if "E2E: established" not in output:

        raise RuntimeError(
            "E2E session not established"
        )

    return {
        "tunnel_id": match.group(1),

        "build_duration_ms": parse_number(
            r"Build duration:\s*([\d.]+)\s*ms",
            output,
        ),

        "e2e_duration_ms": parse_number(
            r"E2E duration:\s*([\d.]+)\s*ms",
            output,
        ),
    }


def parse_file_result(output, request_id):

    for line in output.splitlines():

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

        if (
            data.get("command") == "filetest"
            and data.get("request_id") == request_id
        ):

            return data

    raise RuntimeError(
        "File transfer diagnostic not found"
    )


def preflight(client):

    manifest = read_json(MANIFEST_PATH)

    route = read_json(ROUTE_PATH)

    nodes = manifest["nodes"]

    if len(nodes) != 21:

        raise RuntimeError(
            "Expected 21 manifest nodes"
        )

    if route["route_indexes"] != [1, 6, 11, 16, 21]:

        raise RuntimeError(
            "Unexpected fixed route"
        )

    for node in nodes:

        container = client.containers.get(
            f"p2p-sprint7-{node['name']}"
        )

        if container.status != "running":

            raise RuntimeError(
                f"Node is not running: {node['name']}"
            )

        if container.image.id != manifest["image_id"]:

            raise RuntimeError(
                f"Image mismatch: {node['name']}"
            )

    source = client.containers.get(SOURCE)

    destination = client.containers.get(DESTINATION)

    config = source.attrs["Config"]

    if not (
        config["OpenStdin"]
        and not config["StdinOnce"]
        and config["Tty"]
    ):

        raise RuntimeError(
            "Invalid console attachment configuration"
        )

    expected_hash = file_sha256(LOCAL_FILE)

    actual_hash = remote_sha256(
        source,
        REMOTE_FILE,
    )

    if expected_hash != actual_hash:

        raise RuntimeError(
            "Source file hash mismatch"
        )

    if (
        remote_sha256(source, REMOTE_ROUTE)
        != file_sha256(ROUTE_PATH)
    ):

        raise RuntimeError(
            "Fixed route file hash mismatch"
        )

    return {
        "manifest": manifest,
        "route": route,
        "source": source,
        "destination": destination,
        "file_sha256": expected_hash,
        "file_size": LOCAL_FILE.stat().st_size,
    }


def run_trial(
        console,
        destination,
        metadata,
        config_name,
        repetition,
        directory,
):

    trial_id = (
        f"{config_name}_{repetition:02d}_"
        f"{uuid.uuid4().hex[:8]}"
    )

    config = read_json(
        CONFIG_DIR / f"{config_name}.json"
    )

    trial = {
        "trial_id": trial_id,
        "configuration": config_name,
        "repetition": repetition,
        "started_at": utc_now(),
        "delay_ms": config["delay_ms"],
        "loss_percent": config["loss_percent"],
        "seed": config["seed"],
        "node_indexes": config["node_indexes"],
        "queue_limit": config["queue_limit"],
        "successful": False,
        "sha256_match": False,
        "error": None,
        "cleanup_error": None,
    }

    tunnel_id = None

    started = time.monotonic()

    try:

        # Reset and apply the requested conditions
        # before each independent trial.

        netem_output = run_netem(
            "apply",
            config_name,
        )

        (directory / "netem_apply.log").write_text(
            netem_output,
            encoding="utf-8",
        )

        verify_output = run_netem(
            "verify",
            config_name,
        )

        (directory / "netem_verify.log").write_text(
            verify_output,
            encoding="utf-8",
        )

        build_output = console.execute(
            f"connectroute {REMOTE_ROUTE}",
            BUILD_TIMEOUT,
        )

        (directory / "build.log").write_text(
            build_output,
            encoding="utf-8",
        )

        # Extract ID before parsing remaining metrics,
        # so the tunnel can be cleaned up on errors.

        match = re.search(
            r"(?m)^TunnelID:\s*([0-9a-f]{32})\s*$",
            build_output,
        )

        if match:

            tunnel_id = match.group(1)

        trial.update(
            parse_build(build_output)
        )

        tunnel_id = trial["tunnel_id"]

        health_output = console.execute(
            f"health {tunnel_id}",
            COMMAND_TIMEOUT,
        )

        (directory / "health.log").write_text(
            health_output,
            encoding="utf-8",
        )

        if not re.search(
            r"(?m)^Available:\s*True\s*$",
            health_output,
        ):

            raise RuntimeError(
                "Tunnel health check failed"
            )

        trial["health_duration_ms"] = parse_number(
            r"Probe duration:\s*([\d.]+)\s*ms",
            health_output,
        )

        file_output = console.execute(
            f"filetest {tunnel_id} "
            f"{REMOTE_FILE} {trial_id}",
            FILE_TIMEOUT,
        )

        (directory / "filetest.log").write_text(
            file_output,
            encoding="utf-8",
        )

        file_result = parse_file_result(
            file_output,
            trial_id,
        )

        write_json(
            directory / "file_transfer.json",
            file_result,
        )

        trial["file_result"] = file_result

        if not file_result.get("successful"):

            raise RuntimeError(
                "File transfer failed: "
                + str(file_result.get("error_type"))
            )

        transfer_id = file_result["transfer_id"]

        if not re.fullmatch(
            r"[0-9a-f]{32}",
            transfer_id,
        ):

            raise RuntimeError(
                "Invalid transfer ID"
            )

        source_id = (
            metadata["route"]["contacts"][0]["node_id"]
        )

        destination_id = (
            metadata["route"]["contacts"][-1]["node_id"]
        )

        if file_result["peer_node_id"] != destination_id:

            raise RuntimeError(
                "Unexpected file recipient"
            )

        if file_result["file_size"] != metadata["file_size"]:

            raise RuntimeError(
                "Unexpected file size"
            )

        if (
            file_result["acknowledged_chunks"]
            != file_result["chunk_count"]
        ):

            raise RuntimeError(
                "Not all chunks acknowledged"
            )

        received_path = (
            "/runtime/state/received_files/"
            f"{source_id}/{transfer_id}/test_file.bin"
        )

        received_hash = remote_sha256(
            destination,
            received_path,
        )

        trial["original_sha256"] = (
            metadata["file_sha256"]
        )

        trial["received_sha256"] = received_hash

        trial["sha256_match"] = (
            received_hash
            == metadata["file_sha256"]
            == file_result["sha256"]
        )

        if not trial["sha256_match"]:

            raise RuntimeError(
                "Received file SHA256 mismatch"
            )

        trial["successful"] = True

    except Exception as exc:

        trial["error"] = (
            f"{type(exc).__name__}: {exc}"
        )

    finally:

        if tunnel_id is not None:

            try:

                close_output = console.execute(
                    f"close {tunnel_id}",
                    COMMAND_TIMEOUT,
                )

                (directory / "close.log").write_text(
                    close_output,
                    encoding="utf-8",
                )

                if "Error:" in close_output:

                    raise RuntimeError(
                        "Tunnel close command failed"
                    )

            except Exception as exc:

                trial["cleanup_error"] = (
                    f"{type(exc).__name__}: {exc}"
                )

        trial["finished_at"] = utc_now()

        trial["total_duration_ms"] = (
            time.monotonic() - started
        ) * 1000

        write_json(
            directory / "trial.json",
            trial,
        )

    return trial


def export_csv(path, trials):

    fields = [
        "trial_id",
        "configuration",
        "repetition",
        "delay_ms",
        "loss_percent",
        "seed",
        "successful",
        "sha256_match",
        "tunnel_id",
        "build_duration_ms",
        "e2e_duration_ms",
        "health_duration_ms",
        "file_size",
        "chunk_count",
        "acknowledged_chunks",
        "retries",
        "duration_ms",
        "goodput_mbps",
        "error",
        "cleanup_error",
    ]

    with path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as stream:

        writer = csv.DictWriter(
            stream,
            fieldnames=fields,
            extrasaction="ignore",
        )

        writer.writeheader()

        for trial in trials:

            row = dict(trial)

            row.update(
                trial.get("file_result", {})
            )

            # Preserve the final integrity-aware status.

            row["successful"] = trial["successful"]

            writer.writerow(row)


def describe(values):

    if not values:

        return {
            "n": 0,
        }

    return {
        "n": len(values),
        "min": min(values),
        "max": max(values),
        "mean": statistics.mean(values),
        "median": statistics.median(values),
    }


def summarize(trials, configs):

    result = {}

    for name in configs:

        group = [
            trial
            for trial in trials
            if trial["configuration"] == name
        ]

        successful = [
            trial
            for trial in group
            if trial["successful"]
        ]

        summary = {
            "attempted": len(group),
            "successful": len(successful),
            "failed": len(group) - len(successful),
            "success_rate": (
                len(successful) / len(group)
                if group else None
            ),
        }

        for metric in (
            "build_duration_ms",
            "e2e_duration_ms",
            "health_duration_ms",
        ):

            summary[metric] = describe([
                trial[metric]
                for trial in group
                if metric in trial
            ])

        for metric in (
            "duration_ms",
            "goodput_mbps",
            "retries",
        ):

            summary[metric] = describe([
                trial["file_result"][metric]
                for trial in successful
                if metric in trial["file_result"]
            ])

        result[name] = summary

    return result


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--configs",
        nargs="+",
        choices=CONFIGURATIONS,
        default=list(CONFIGURATIONS),
    )

    args = parser.parse_args()

    if not 1 <= args.repeats <= 100:

        parser.error(
            "--repeats must be between 1 and 100"
        )

    if len(set(args.configs)) != len(args.configs):

        parser.error(
            "Duplicate configurations"
        )

    run_id = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    run_dir = RESULTS_ROOT / run_id

    run_dir.mkdir(
        parents=True,
        exist_ok=False,
    )

    client = docker.from_env()

    console = None

    trials = []

    suite_error = None

    cleanup_error = None

    planned = (
        len(args.configs) * args.repeats
    )

    try:

        metadata = preflight(client)

        write_json(
            run_dir / "manifest.json",
            {
                "schema_version": 1,
                "run_id": run_id,
                "started_at": utc_now(),
                "configs": args.configs,
                "repeats": args.repeats,
                "planned_trials": planned,
                "file_sha256": metadata["file_sha256"],
                "file_size": metadata["file_size"],
                "network_manifest": metadata["manifest"],
                "route": metadata["route"],
                "underlay": "restricted",
                "netem_direction": "egress",
                "timebase": "monotonic",
                "docker_sdk_version": docker.__version__,
                "python_version": sys.version,
                "runner_sha256": file_sha256(
                    Path(__file__)
                ),
            },
        )

        write_json(
            run_dir / "netem_configs.json",
            {
                name: read_json(
                    CONFIG_DIR / f"{name}.json"
                )
                for name in args.configs
            },
        )

        print("SPRINT7 NETEM EXPERIMENT")

        print(f"Run ID: {run_id}")

        print(f"Planned trials: {planned}")

        console = Console(
            client,
            metadata["source"],
        )

        # Alternate configurations between rounds,
        # instead of completing all runs of one mode
        # before moving to the next mode.

        for repetition in range(
            1,
            args.repeats + 1,
        ):

            for name in args.configs:

                directory = run_dir / (
                    f"{repetition:02d}_{name}"
                )

                directory.mkdir()

                print(
                    f"\n[{len(trials) + 1}/{planned}] "
                    f"{name}, repetition {repetition}",
                    flush=True,
                )

                trial = run_trial(
                    console,
                    metadata["destination"],
                    metadata,
                    name,
                    repetition,
                    directory,
                )

                trials.append(trial)

                write_json(
                    run_dir / "trials.json",
                    trials,
                )

                export_csv(
                    run_dir / "trials.csv",
                    trials,
                )

                print(
                    "Successful:",
                    trial["successful"],
                    flush=True,
                )

                if trial["successful"]:

                    result = trial["file_result"]

                    print(
                        "Goodput:",
                        f"{result['goodput_mbps']:.6f}",
                        "Mbps",
                    )

                    print(
                        "SHA256 match:",
                        trial["sha256_match"],
                    )

                else:

                    print(
                        "Error:",
                        trial["error"],
                    )

                # Abort if console synchronization is
                # uncertain. Do not send further commands
                # into a potentially busy console.

                if (
                    trial["cleanup_error"]
                    or (
                        trial["error"]
                        and trial["error"].startswith(
                            "TimeoutError:"
                        )
                    )
                ):

                    raise RuntimeError(
                        "Console synchronization or "
                        "tunnel cleanup failed"
                    )

    except Exception as exc:

        suite_error = (
            f"{type(exc).__name__}: {exc}"
        )


    finally:

        cleanup_errors = []

        if console is not None:

            try:

                console.close()


            except Exception as exc:

                cleanup_errors.append(

                    f"Console close failed: {exc}"

                )

        try:

            client.close()


        except Exception as exc:

            cleanup_errors.append(

                f"Docker client close failed: {exc}"

            )

        try:

            cleanup_output = run_netem(
                "clear",
                "baseline",
            )

            cleanup_output += run_netem(
                "verify",
                "baseline",
            )

            (run_dir / "cleanup.log").write_text(
                cleanup_output,
                encoding="utf-8",
            )


        except Exception as exc:

            cleanup_errors.append(

                f"Netem cleanup failed: {exc}"

            )

        cleanup_error = (

            "; ".join(cleanup_errors)

            if cleanup_errors

            else None

        )

        successful = sum(
            trial["successful"]
            for trial in trials
        )

        summary = {
            "run_id": run_id,
            "finished_at": utc_now(),
            "planned": planned,
            "completed": len(trials),
            "successful": successful,
            "failed": len(trials) - successful,
            "suite_error": suite_error,
            "cleanup_error": cleanup_error,
            "configurations": summarize(
                trials,
                args.configs,
            ),
            "passed": (
                len(trials) == planned
                and successful == planned
                and suite_error is None
                and cleanup_error is None
            ),
        }

        write_json(
            run_dir / "summary.json",
            summary,
        )

        print("\nSPRINT7 NETEM SUMMARY")

        print("Planned:", planned)

        print("Completed:", len(trials))

        print("Successful:", successful)

        print("Failed:", len(trials) - successful)

        print("Suite error:", suite_error)

        print("Cleanup error:", cleanup_error)

        print("Passed:", summary["passed"])

        print("Results:", run_dir)

    return 0 if summary["passed"] else 1


if __name__ == "__main__":

    raise SystemExit(main())
