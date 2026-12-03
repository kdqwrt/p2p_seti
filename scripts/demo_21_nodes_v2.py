
from __future__ import annotations

import argparse
import json
import socket
import sys
import csv
from dataclasses import asdict, replace
from datetime import datetime, timezone
from pathlib import Path
import os
import signal
import subprocess
import time
from uuid import uuid4
ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src"))

sys.path.insert(0, str(ROOT))

from experiments.bootstrap_topologies import build_topology

from p2p.config import NodeConfig
from p2p.identity.identity import load_or_create_identity
from p2p.routing.distance import bucket_index

import random

NODE_COUNT = 21
K_BUCKET_SIZE = 4
ALPHA = 3
REPLICATION_FACTOR = 3
CONVERGENCE_SUCCESS_THRESHOLD = 0.95
CONVERGENCE_CONTACT_THRESHOLD = 0.10

CONVERGENCE_REQUIRED_ROUNDS = 2
CONVERGENCE_WINDOW_SECONDS = 10.0
CONVERGENCE_MAX_ROUNDS = 20

CONVERGENCE_RANDOM_SEED = 42
MULTIHOP_REQUIRED_LOOKUPS = 30
MULTIHOP_RANDOM_SEED = 43
REPLICA_RECOVERY_TIMEOUT_SECONDS = 60.0
REPLICA_RECOVERY_POLL_SECONDS = 1.0
TUNNEL_POOL_READY_TIMEOUT_SECONDS = 120.0
TUNNEL_RECOVERY_TIMEOUT_SECONDS = 120.0
TUNNEL_POLL_SECONDS = 1.0


HOST = "127.0.0.1"
PORT_RANGE_START = 20000
PORT_RANGE_END = 40000
STATE_ROOT = ROOT / "state" / "sprint6"

RESULTS_ROOT = (
    ROOT / "experiments" / "results" / "sprint6"
)


def write_json(path: Path, data: dict) -> None:
    """Сохраняет данные в JSON."""

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    path.write_text(
        json.dumps(
            data,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )



def unused_ports(count: int) -> list[int]:
    """Выделяет свободные TCP-порты для стенда."""

    if count <= 0:
        raise ValueError(
            "Port count must be positive"
        )

    candidates = list(
        range(
            PORT_RANGE_START,
            PORT_RANGE_END + 1,
        )
    )

    random.SystemRandom().shuffle(
        candidates
    )

    sockets = []
    ports = []

    try:

        for port in candidates:

            sock = socket.socket(
                socket.AF_INET,
                socket.SOCK_STREAM,
            )

            try:
                if os.name == "nt":
                    sock.setsockopt(
                        socket.SOL_SOCKET,
                        socket.SO_EXCLUSIVEADDRUSE,
                        1,
                    )

                sock.bind((HOST, port))
                sock.listen(1)

            except OSError:
                sock.close()
                continue
            sockets.append(sock)
            ports.append(port)
            if len(ports) == count:
                return ports

        raise RuntimeError(
            f"Unable to allocate {count} "
            "available TCP ports"
        )

    finally:
        for sock in sockets:
            sock.close()


def config_for(
    base: NodeConfig,
    state_root: Path,
    logs_root: Path,
    name: str,
    port: int,
    bootstrap_peers: list[dict],
) -> NodeConfig:
    """Создаёт индивидуальную конфигурацию узла."""

    config = replace(
        base,

        node_state_dir=str(
            state_root / name
        ),

        log_file=str(
            logs_root / f"{name}.log"
        ),

        listen_host=HOST,
        listen_port=port,

        bootstrap_peers=bootstrap_peers,

        node_id_bits=256,
        k_bucket_size=K_BUCKET_SIZE,
        alpha=ALPHA,

        transport_mode="ake",

        tls_peers=[],

        ake_max_packet=65536,
        ake_max_message=60000,
        ake_handshake_timeout_ms=5000,

        tunnel_relay_count=3,
        tunnel_pool_size=3,

        log_level="INFO",
    )

    config.validate()

    return config


def prepare_network(
    *,
    base_config: Path,
    topology: str = "star",
) -> Path:

    base = NodeConfig.from_file(
        base_config
    )
    plan = build_topology(
        topology,
        count=NODE_COUNT,
    )

    run_id = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    run_state = (
        STATE_ROOT / run_id
    )

    run_results = (
        RESULTS_ROOT / run_id
    )

    nodes_dir = (
        run_state / "nodes"
    )

    configs_dir = (
        run_results / "configs"
    )

    logs_dir = (
        run_results / "logs"
    )

    run_state.mkdir(
        parents=True,
        exist_ok=False,
    )

    run_results.mkdir(
        parents=True,
        exist_ok=False,
    )

    for directory in (
        nodes_dir,
        configs_dir,
        logs_dir,
    ):
        directory.mkdir()

    ports = unused_ports(
        NODE_COUNT
    )

    identities = []

    # Создаём отдельную долговременную
    # идентичность для каждого участника.

    for index in range(NODE_COUNT):

        name = f"node-{index + 1:02d}"

        state_dir = (
            nodes_dir / name
        )

        state_dir.mkdir()

        identity = load_or_create_identity(
            state_dir
        )

        identities.append(
            identity
        )

    node_ids = [
        identity.node_id.hex()
        for identity in identities
    ]

    if len(set(node_ids)) != NODE_COUNT:
        raise RuntimeError(
            "Duplicate NodeID detected"
        )

    if len(set(ports)) != NODE_COUNT:
        raise RuntimeError(
            "Duplicate TCP port detected"
        )

    manifest_nodes = []

    print("=" * 60)
    print("SPRINT 6: NETWORK PREPARATION")
    print("=" * 60)

    # Начальная конфигурация star.
    # Первый узел является bootstrap.
    # Остальные знают только его контакт.

    for index in range(NODE_COUNT):

        name = f"node-{index + 1:02d}"

        bootstrap_indices = list(
            plan["nodes"][index]["bootstrap_nodes"]
        )

        # Последний узел кольца подключается
        # также к первому узлу.
        #
        # К этому моменту первый узел
        # уже запущен.

        closing_edge = plan.get("closing_edge")

        if (
                closing_edge is not None
                and index == closing_edge[0]
        ):
            closing_peer = closing_edge[1]

            if closing_peer not in bootstrap_indices:
                bootstrap_indices.append(
                    closing_peer
                )

        bootstrap_peers = [
            {
                "host": HOST,
                "port": ports[peer_index],
                "node_id": node_ids[peer_index],
            }
            for peer_index in bootstrap_indices
        ]

        config = config_for(
            base=base,
            state_root=nodes_dir,
            logs_root=logs_dir,
            name=name,
            port=ports[index],
            bootstrap_peers=bootstrap_peers,
        )

        config_path = (
            configs_dir / f"{name}.json"
        )

        write_json(
            config_path,
            asdict(config),
        )

        # Проверяем возможность повторного
        # чтения сформированной конфигурации.

        restored = NodeConfig.from_file(
            config_path
        )

        if restored != config:

            raise RuntimeError(
                f"Config roundtrip failed: {name}"
            )

        manifest_nodes.append(
            {
                "index": index,
                "name": name,

                "node_id": node_ids[index],

                "host": HOST,
                "port": ports[index],

                "config_path": str(
                    config_path
                ),

                "state_dir": config.node_state_dir,

                "log_file": config.log_file,

                "bootstrap_peers": bootstrap_peers,
                "bootstrap_indices": bootstrap_indices,

                "start_order": index + 1,
            }
        )

        print(
            f"{name}: "
            f"port={ports[index]} "
            f"id={node_ids[index][:16]} "
            f"bootstrap={len(bootstrap_peers)}"
        )

    # Полный перечень участников хранится
    # исключительно у оркестратора.
    #
    # Рабочие узлы не получают manifest
    # и не используют его для DHT lookup.

    manifest = {
        "schema_version": 1,

        "run_id": run_id,

        "timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "stage": 6,

        "level": "advanced",

        "status": "prepared",

        "topology": topology,

        "topology_plan": plan,

        "closing_edge": plan.get("closing_edge"),

        "node_count": NODE_COUNT,

        "parameters": {
            "node_id_bits": 256,

            "k": K_BUCKET_SIZE,

            "alpha": ALPHA,

            "replication_factor": (
                REPLICATION_FACTOR
            ),

            "transport_mode": "ake",

            "tunnel_relay_count": 3,

            "tunnel_pool_size": 3,

            "connect_timeout_ms": (
                base.connect_timeout_ms
            ),

            "read_timeout_ms": (
                base.read_timeout_ms
            ),

            "ping_timeout_ms": (
                base.ping_timeout_ms
            ),

            "ake_handshake_timeout_ms": 5000,
        },

        "seed_indices": plan["seed_indices"],

        "state_root": str(
            run_state
        ),

        "results_root": str(
            run_results
        ),

        "nodes": manifest_nodes,
    }

    manifest_path = (
        run_results / "manifest.json"
    )

    write_json(
        manifest_path,
        manifest,
    )

    print()
    print("=" * 60)
    print("NETWORK PREPARATION COMPLETED")
    print("=" * 60)

    print(
        f"Nodes: {NODE_COUNT}"
    )

    print(
        f"Unique identities: "
        f"{len(set(node_ids))}"
    )

    print(
        f"Unique ports: "
        f"{len(set(ports))}"
    )

    print(
        f"K: {K_BUCKET_SIZE}"
    )

    print(
        f"Alpha: {ALPHA}"
    )

    print(
        f"Replication: {REPLICATION_FACTOR}"
    )

    print("Transport: AKE")

    print(f"Topology: {topology}")

    print(
        f"Configs: {configs_dir}"
    )

    print(
        f"State: {run_state}"
    )

    print(
        f"Manifest: {manifest_path}"
    )

    return manifest_path


def wait_for_node(
    process: subprocess.Popen,
    host: str,
    port: int,
    timeout: float = 30.0,
) -> None:
    """Ожидает доступности TCP-сервера узла."""

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        if process.poll() is not None:

            raise RuntimeError(
                f"Node process exited: "
                f"pid={process.pid}, "
                f"code={process.returncode}"
            )

        try:
            with socket.create_connection(
                (host, port),
                timeout=0.5,
            ):
                return

        except OSError:
            time.sleep(0.2)

    raise TimeoutError(
        f"Node is unavailable: {host}:{port}"
    )


class NetworkRunner:
    """Управляет независимыми процессами стенда."""

    def __init__(
        self,
        manifest_path: Path,
    ) -> None:

        self.manifest_path = manifest_path

        self.manifest = json.loads(
            manifest_path.read_text(
                encoding="utf-8"
            )
        )

        self.results_dir = (
            manifest_path.parent
        )

        self.processes: dict[
            str,
            subprocess.Popen,
        ] = {}

        self.events: list[dict] = []

    def record_event(
        self,
        event: str,
        **fields,
    ) -> None:

        self.events.append(
            {
                "timestamp_utc": datetime.now(
                    timezone.utc
                ).isoformat(),

                "monotonic_ns": time.monotonic_ns(),

                "event": event,

                **fields,
            }
        )

        write_json(
            self.results_dir / "lifecycle.json",
            {
                "run_id": self.manifest["run_id"],
                "events": self.events,
            },
        )

    def start_node(
        self,
        node: dict,
    ) -> None:

        name = node["name"]

        if name in self.processes:

            raise RuntimeError(
                f"Node already registered: {name}"
            )

        config_path = Path(
            node["config_path"]
        )

        config = NodeConfig.from_file(
            config_path
        )

        if config.transport_mode != "ake":

            raise RuntimeError(
                f"Invalid transport: {name}"
            )

        if config.k_bucket_size != 4:

            raise RuntimeError(
                f"Invalid K: {name}"
            )

        if config.alpha != 3:

            raise RuntimeError(
                f"Invalid alpha: {name}"
            )

        identity = load_or_create_identity(
            config.node_state_dir
        )

        if (
            identity.node_id.hex()
            != node["node_id"]
        ):

            raise RuntimeError(
                f"NodeID mismatch: {name}"
            )

        output_path = (
            self.results_dir
            / "logs"
            / f"{name}.console.log"
        )

        command = [
            sys.executable,
            "-u",
            str(ROOT / "main.py"),
            "--config",
            str(config_path),
            "--interactive",
        ]

        env = os.environ.copy()

        old_pythonpath = env.get(
            "PYTHONPATH",
            "",
        )

        env["PYTHONPATH"] = os.pathsep.join(
            item
            for item in (
                str(ROOT / "src"),
                old_pythonpath,
            )
            if item
        )

        env["PYTHONUNBUFFERED"] = "1"

        options = {}

        if os.name == "nt":

            options["creationflags"] = (
                subprocess.CREATE_NEW_PROCESS_GROUP
            )

        else:

            options["start_new_session"] = True

        started_at = time.perf_counter()

        with output_path.open("ab") as output:

            process = subprocess.Popen(
                command,

                cwd=str(ROOT),

                env=env,

                stdin=subprocess.PIPE,

                stdout=output,

                stderr=subprocess.STDOUT,

                **options,
            )

        # Регистрируем процесс до ожидания.
        # При ошибке запуска он также будет
        # обработан при остановке стенда.

        self.processes[name] = process

        self.record_event(
            "node_process_created",

            node=name,

            pid=process.pid,

            port=config.listen_port,
        )

        wait_for_node(
            process,

            config.listen_host,

            config.listen_port,
        )

        duration_ms = (
            time.perf_counter()
            - started_at
        ) * 1000

        self.record_event(
            "node_tcp_ready",

            node=name,

            pid=process.pid,

            node_id=node["node_id"],

            port=config.listen_port,

            duration_ms=round(
                duration_ms,
                3,
            ),
        )

        print(
            f"[STARTED] {name}: "
            f"pid={process.pid} "
            f"port={config.listen_port} "
            f"time={duration_ms:.2f} ms"
        )

    def start_all(self) -> None:

        self.manifest["status"] = (
            "starting"
        )

        write_json(
            self.manifest_path,
            self.manifest,
        )

        self.record_event(
            "network_start_begin"
        )

        started_at = time.perf_counter()

        try:

            for node in self.manifest["nodes"]:

                self.start_node(node)

            self.check_all_alive()

        except BaseException:

            self.manifest["status"] = (
                "startup_failed"
            )

            write_json(
                self.manifest_path,
                self.manifest,
            )

            self.record_event(
                "network_start_failed"
            )

            raise

        duration_ms = (
            time.perf_counter()
            - started_at
        ) * 1000

        self.manifest["status"] = (
            "tcp_ready"
        )

        self.manifest["started_nodes"] = (
            len(self.processes)
        )

        self.manifest["startup_duration_ms"] = (
            round(duration_ms, 3)
        )

        write_json(
            self.manifest_path,
            self.manifest,
        )

        self.record_event(
            "network_tcp_ready",

            started_nodes=len(
                self.processes
            ),

            duration_ms=round(
                duration_ms,
                3,
            ),
        )

        print()
        print("=" * 60)
        print("NETWORK START COMPLETED")
        print("=" * 60)

        print(
            f"Started nodes: "
            f"{len(self.processes)}"
        )

        print(
            f"Startup duration: "
            f"{duration_ms:.2f} ms"
        )

        print("Transport: AKE")

        print(
            "TCP readiness: True"
        )

        print(
            "DHT convergence: not checked"
        )

    def check_all_alive(self) -> None:

        failed = [
            name

            for name, process
            in self.processes.items()

            if process.poll() is not None
        ]

        if failed:

            raise RuntimeError(
                "Stopped node processes: "
                + ", ".join(failed)
            )

        expected = self.manifest[
            "node_count"
        ]

        if len(self.processes) != expected:

            raise RuntimeError(
                f"Expected {expected} nodes, "
                f"started {len(self.processes)}"
            )

    def request_diagnostic(
            self,
            name: str,
            command: str,
            *args: str,
            timeout: float = 60.0,
            request_id: str | None = None,
            on_wait=None,
    ) -> dict:
        """Отправляет команду и получает JSON-ответ узла."""

        if command not in (
                "lookup",
                "buckets",
                "publishrecord",
                "localrecord",
                "findvalue",
                "lookupfault",
                "poolcreate",
                "poolinfo",
                "sendtest",
                "messagecheck",
                "findvaluenocache",
        ):
            raise ValueError(
                f"Unsupported diagnostic command: {command}"
            )

        process = self.processes.get(name)

        if process is None:
            raise ValueError(
                f"Unknown node: {name}"
            )

        if process.poll() is not None:
            raise RuntimeError(
                f"Node is not running: {name}"
            )

        if process.stdin is None:
            raise RuntimeError(
                f"Node stdin is unavailable: {name}"
            )

        if request_id is None:
            request_id = uuid4().hex

        line = " ".join(
            (
                command,
                *args,
                request_id,
            )
        )

        output_path = (
            self.results_dir
            / "logs"
            / f"{name}.console.log"
        )

        prefix = b"DIAGNOSTIC_JSON "

        started_ns = time.monotonic_ns()

        with output_path.open("rb") as output:

            # Пропускаем ранее записанные результаты.
            output.seek(0, os.SEEK_END)

            process.stdin.write(
                (line + "\n").encode("utf-8")
            )

            process.stdin.flush()

            deadline = time.monotonic() + timeout

            pending = b""

            while time.monotonic() < deadline:
                if on_wait is not None:
                    on_wait()

                if process.poll() is not None:

                    raise RuntimeError(
                        f"Node stopped during diagnostic: "
                        f"{name}"
                    )

                chunk = output.read()

                if chunk:

                    pending += chunk

                    lines = pending.split(b"\n")

                    # Последняя строка может быть
                    # ещё не полностью записана.
                    pending = lines.pop()

                    for raw_line in lines:

                        raw_line = raw_line.strip()

                        if not raw_line.startswith(
                            prefix
                        ):
                            continue

                        raw_json = raw_line[
                            len(prefix):
                        ]

                        result = json.loads(
                            raw_json.decode("utf-8")
                        )

                        if (
                            result.get("request_id")
                            != request_id
                        ):
                            continue

                        if (
                            result.get("command")
                            != command
                        ):
                            raise RuntimeError(
                                "Diagnostic command mismatch"
                            )

                        if (
                            result.get("schema_version")
                            != 1
                        ):
                            raise RuntimeError(
                                "Unsupported diagnostic schema"
                            )

                        self.record_event(
                            "diagnostic_completed",

                            node=name,

                            command=command,

                            request_id=request_id,

                            ok=result.get("ok"),

                            duration_ms=round(
                                (
                                    time.monotonic_ns()
                                    - started_ns
                                ) / 1_000_000,
                                3,
                            ),
                        )

                        return result

                time.sleep(0.05)

        self.record_event(
            "diagnostic_timeout",

            node=name,

            command=command,

            request_id=request_id,
        )

        raise TimeoutError(
            f"Diagnostic response timeout: "
            f"{name}, command={command}"
        )

    def get_routing_snapshot(
        self,
        name: str,
    ) -> dict:
        """Получает состояние routing table одного узла."""

        result = self.request_diagnostic(
            name,
            "buckets",
        )

        if result.get("ok") is not True:
            raise RuntimeError(
                f"Routing snapshot failed: {name}"
            )

        node = next(
            item
            for item in self.manifest["nodes"]
            if item["name"] == name
        )

        if result["node_id"] != node["node_id"]:
            raise RuntimeError(
                f"Snapshot NodeID mismatch: {name}"
            )

        if result["transport_mode"] != "ake":
            raise RuntimeError(
                f"Invalid transport: {name}"
            )

        if result["k"] != K_BUCKET_SIZE:
            raise RuntimeError(
                f"Invalid K: {name}"
            )

        if result["alpha"] != ALPHA:
            raise RuntimeError(
                f"Invalid alpha: {name}"
            )

        if result["bucket_count"] != 256:
            raise RuntimeError(
                f"Invalid bucket count: {name}"
            )

        if len(result["buckets"]) != 256:
            raise RuntimeError(
                f"Incomplete bucket export: {name}"
            )

        return result

    def get_all_routing_snapshots(
        self,
    ) -> list[dict]:

        snapshots = []

        for node in self.manifest["nodes"]:

            name = node["name"]
            process = self.processes.get(name)
            if (
                process is None
                or process.poll() is not None
            ):
                continue
            snapshot = self.get_routing_snapshot(
                name
            )

            snapshots.append({
                "name": name,
                **snapshot,
            })

        return snapshots

    def lookup(
        self,
        source_name: str,
        target_node_id: str,
    ) -> dict:
        """Запускает реальный DHT lookup на выбранном узле."""

        result = self.request_diagnostic(
            source_name,
            "lookup",
            target_node_id,
            timeout=60.0,
        )

        source = next(
            item
            for item in self.manifest["nodes"]
            if item["name"] == source_name
        )

        if (
            result["initiator_node_id"]
            != source["node_id"]
        ):
            raise RuntimeError(
                "Lookup initiator mismatch"
            )

        if (
            result["target_node_id"]
            != target_node_id
        ):
            raise RuntimeError(
                "Lookup target mismatch"
            )

        return result


    def check_diagnostics(self) -> None:
        """Проверяет диагностический интерфейс стенда."""

        print()
        print("=" * 60)
        print("NETWORK DIAGNOSTICS")
        print("=" * 60)

        self.check_all_alive()

        snapshots = (
            self.get_all_routing_snapshots()
        )

        if len(snapshots) != NODE_COUNT:

            raise RuntimeError(
                "Incomplete network snapshot"
            )

        for snapshot in snapshots:

            print(
                f"{snapshot['name']}: "
                f"contacts={snapshot['total_contacts']} "
                f"buckets={snapshot['bucket_count']} "
                f"nonempty="
                f"{snapshot['nonempty_buckets']}"
            )

        total_contacts = sum(
            snapshot["total_contacts"]
            for snapshot in snapshots
        )

        write_json(
            self.results_dir
            / "diagnostic_snapshots.json",

            {
                "run_id": self.manifest["run_id"],
                "topology": self.manifest["topology"],
                "node_count": len(snapshots),
                "total_contacts": total_contacts,
                "nodes": snapshots,
            },
        )


        source = self.manifest["nodes"][1]
        target = self.manifest["nodes"][0]
        result = self.lookup(
            source["name"],

            target["node_id"],
        )

        write_json(
            self.results_dir
            / "diagnostic_lookup.json",

            {
                "run_id": self.manifest["run_id"],
                "source": source["name"],
                "target": target["name"],
                "purpose": "diagnostic_smoke_check",
                "result": result,
            },
        )

        print()
        print("Diagnostic lookup:")
        print(
            f"Source: {source['name']}"
        )
        print(
            f"Target: {target['name']}"
        )
        print(
            f"Found: {result.get('found')}"
        )
        print(
            f"RPC: {result.get('rpc_count')}"
        )
        print(
            f"Iterations: {result.get('iterations')}"
        )
        print(
            f"Duration: {result.get('duration_ms')} ms"
        )
        if (
            result.get("ok") is not True
            or result.get("found") is not True
        ):

            raise RuntimeError(
                "Diagnostic lookup failed"
            )

        self.record_event(
            "network_diagnostics_completed",
            snapshots=len(snapshots),
            total_contacts=total_contacts,
            lookup_found=True,
        )

        print()
        print("=" * 60)
        print("NETWORK DIAGNOSTICS COMPLETED")
        print("=" * 60)
        print(
            f"Routing snapshots: {len(snapshots)}"
        )
        print(
            f"Total contacts: {total_contacts}"
        )
        print("Lookup successful: True")


    def build_convergence_pairs(
        self,
        random_seed: int,
    ) -> list[dict]:
        """Формирует фиксированный контрольный набор."""

        nodes = self.manifest["nodes"]
        rng = random.Random(random_seed)
        pairs = []

        # Каждый узел выполняет один lookup
        # в рамках контрольного раунда.

        for source in nodes:

            candidates = [
                target
                for target in nodes
                if target["node_id"]
                != source["node_id"]
            ]

            target = rng.choice(candidates)

            pairs.append({
                "source": source["name"],
                "source_node_id": (
                    source["node_id"]
                ),
                "target": target["name"],
                "target_node_id": (
                    target["node_id"]
                ),
            })

        write_json(
            self.results_dir
            / "convergence_pairs.json",

            {
                "run_id": self.manifest["run_id"],
                "random_seed": random_seed,
                "pair_count": len(pairs),
                "pairs": pairs,
            },
        )

        return pairs


    def run_convergence_round(
        self,
        round_number: int,
        pairs: list[dict],
    ) -> dict:
        """Выполняет один полный контрольный раунд."""

        self.check_all_alive()

        started_ns = time.monotonic_ns()

        results = []

        successful = 0

        total_rpc = 0

        total_iterations = 0

        print()
        print(
            f"CONVERGENCE ROUND {round_number}"
        )

        for index, pair in enumerate(
            pairs,
            start=1,
        ):

            try:

                result = self.lookup(
                    pair["source"],
                    pair["target_node_id"],
                )

            except (
                TimeoutError,
                RuntimeError,
                OSError,
            ) as exc:

                result = {
                    "ok": False,

                    "found": False,

                    "error_type": (
                        type(exc).__name__
                    ),

                    "error": str(exc),
                }

            found = (
                result.get("ok") is True
                and result.get("found") is True
            )

            if found:
                successful += 1

            total_rpc += result.get(
                "rpc_count",
                0,
            )

            total_iterations += result.get(
                "iterations",
                0,
            )

            results.append({
                "index": index,
                **pair,
                "successful": found,
                "result": result,
            })

            print(
                f"  [{index:02d}/{len(pairs)}] "
                f"{pair['source']} -> "
                f"{pair['target']}: "
                f"found={found} "
                f"rpc={result.get('rpc_count', 0)} "
                f"iterations="
                f"{result.get('iterations', 0)}"
            )

        self.check_all_alive()

        snapshots = (
            self.get_all_routing_snapshots()
        )

        if len(snapshots) != NODE_COUNT:

            raise RuntimeError(
                "Incomplete convergence snapshot"
            )

        total_contacts = sum(
            snapshot["total_contacts"]
            for snapshot in snapshots
        )

        success_rate = (
            successful / len(pairs)
        )

        finished_ns = time.monotonic_ns()

        round_result = {
            "round": round_number,

            "started_monotonic_ns": started_ns,

            "finished_monotonic_ns": finished_ns,

            "duration_ms": (
                (finished_ns - started_ns)
                / 1_000_000
            ),

            "attempted": len(pairs),

            "successful": successful,

            "failed": len(pairs) - successful,

            "success_rate": success_rate,

            "success_threshold_met": (
                success_rate
                >= CONVERGENCE_SUCCESS_THRESHOLD
            ),

            "total_contacts": total_contacts,

            "total_rpc": total_rpc,

            "total_iterations": total_iterations,

            "routing_sizes": {
                snapshot["name"]:
                snapshot["total_contacts"]

                for snapshot in snapshots
            },

            "lookups": results,
        }

        write_json(
            self.results_dir
            / f"convergence_round_{round_number:02d}.json",

            round_result,
        )

        write_json(
            self.results_dir
            / f"routing_round_{round_number:02d}.json",

            {
                "run_id": self.manifest["run_id"],

                "round": round_number,

                "total_contacts": total_contacts,

                "nodes": snapshots,
            },
        )

        print()
        print(
            f"Success: {successful}/{len(pairs)}"
        )

        print(
            f"Success rate: "
            f"{success_rate * 100:.2f}%"
        )

        print(
            f"Total routing contacts: "
            f"{total_contacts}"
        )

        print(
            f"Total RPC: {total_rpc}"
        )

        return round_result



    def wait_for_convergence(
        self,
        cold_started_ns: int,
        pairs: list[dict],
    ) -> dict:
        """Определяет операционную сходимость сети."""

        rounds = []

        previous_round = None

        successful_rounds = 0

        converged = False

        print()
        print("=" * 60)
        print("DHT CONVERGENCE")
        print("=" * 60)

        print(
            f"Control pairs: {len(pairs)}"
        )

        print(
            "Required success rate: 95%"
        )

        print(
            "Maximum contact change: 10%"
        )

        print(
            "Required consecutive rounds: 2"
        )

        print(
            f"Observation window: "
            f"{CONVERGENCE_WINDOW_SECONDS} s"
        )

        for round_number in range(
            1,
            CONVERGENCE_MAX_ROUNDS + 1,
        ):

            if previous_round is not None:

                # Обеспечиваем минимальное окно
                # между последовательными раундами.

                time.sleep(
                    CONVERGENCE_WINDOW_SECONDS
                )

            current_round = (
                self.run_convergence_round(
                    round_number,
                    pairs,
                )
            )

            success_met = current_round[
                "success_threshold_met"
            ]

            if success_met:

                successful_rounds += 1

            else:

                successful_rounds = 0

            contact_change = None

            contact_threshold_met = False

            observation_seconds = None

            if previous_round is not None:

                previous_contacts = (
                    previous_round["total_contacts"]
                )

                current_contacts = (
                    current_round["total_contacts"]
                )

                observation_seconds = (
                    current_round[
                        "finished_monotonic_ns"
                    ]
                    - previous_round[
                        "finished_monotonic_ns"
                    ]
                ) / 1_000_000_000

                if previous_contacts > 0:

                    contact_change = abs(
                        current_contacts
                        - previous_contacts
                    ) / previous_contacts

                    contact_threshold_met = (
                        contact_change
                        <= CONVERGENCE_CONTACT_THRESHOLD

                        and observation_seconds
                        >= CONVERGENCE_WINDOW_SECONDS
                    )

            current_round[
                "consecutive_successful_rounds"
            ] = successful_rounds

            current_round[
                "contact_change_ratio"
            ] = contact_change

            current_round[
                "contact_threshold_met"
            ] = contact_threshold_met

            current_round[
                "observation_seconds"
            ] = observation_seconds

            converged = (
                successful_rounds
                >= CONVERGENCE_REQUIRED_ROUNDS

                and contact_threshold_met
            )

            current_round[
                "converged"
            ] = converged

            rounds.append(current_round)

            # Дополняем сохранённый результат
            # раунда рассчитанными критериями.

            write_json(
                self.results_dir
                / (
                    f"convergence_round_"
                    f"{round_number:02d}.json"
                ),

                current_round,
            )

            print()

            print(
                f"Consecutive successful rounds: "
                f"{successful_rounds}"
            )

            if contact_change is not None:

                print(
                    f"Contact change: "
                    f"{contact_change * 100:.2f}%"
                )

            else:

                print(
                    "Contact change: "
                    "baseline not available"
                )

            print(
                f"Converged: {converged}"
            )

            if converged:

                break

            previous_round = current_round

        finished_ns = time.monotonic_ns()

        elapsed_ms = (
            finished_ns - cold_started_ns
        ) / 1_000_000

        result = {
            "run_id": self.manifest["run_id"],

            "topology": self.manifest["topology"],

            "node_count": NODE_COUNT,

            "converged": converged,

            "rounds_completed": len(rounds),

            "cold_convergence_ms": (
                elapsed_ms
                if converged
                else None
            ),

            "experiment_elapsed_ms": elapsed_ms,

            "criteria": {
                "success_threshold": (
                    CONVERGENCE_SUCCESS_THRESHOLD
                ),

                "contact_change_threshold": (
                    CONVERGENCE_CONTACT_THRESHOLD
                ),

                "required_consecutive_rounds": (
                    CONVERGENCE_REQUIRED_ROUNDS
                ),

                "minimum_observation_seconds": (
                    CONVERGENCE_WINDOW_SECONDS
                ),

                "maximum_rounds": (
                    CONVERGENCE_MAX_ROUNDS
                ),

                "control_pairs": len(pairs),

                "random_seed": (
                    CONVERGENCE_RANDOM_SEED
                ),
            },

            "rounds": [
                {
                    key: value

                    for key, value in item.items()

                    if key != "lookups"
                }

                for item in rounds
            ],
        }

        write_json(
            self.results_dir
            / "convergence.json",

            result,
        )

        self.manifest["convergence"] = {
            "converged": converged,

            "rounds_completed": len(rounds),

            "cold_convergence_ms": (
                result["cold_convergence_ms"]
            ),
        }

        write_json(
            self.manifest_path,

            self.manifest,
        )

        self.record_event(
            "convergence_completed",

            converged=converged,

            rounds_completed=len(rounds),

            cold_convergence_ms=(
                result["cold_convergence_ms"]
            ),
        )

        print()
        print("=" * 60)
        print("DHT CONVERGENCE RESULT")
        print("=" * 60)

        print(
            f"Converged: {converged}"
        )

        print(
            f"Rounds completed: {len(rounds)}"
        )

        if converged:

            print(
                f"Cold convergence time: "
                f"{elapsed_ms:.2f} ms"
            )

        else:

            print(
                "Convergence criteria not reached"
            )

        return result


    def validate_routing_tables(
        self,
        snapshots: list[dict],
    ) -> dict:
        """Проверяет корректность таблиц маршрутизации."""

        nodes = self.manifest["nodes"]

        expected_nodes = {
            node["node_id"]: node
            for node in nodes
        }

        errors = []

        node_results = []

        seen_nodes = set()

        incomplete_nodes = 0

        total_contacts = 0

        total_buckets = 0

        max_bucket_size = 0

        if len(snapshots) != NODE_COUNT:

            errors.append(
                "Incomplete network snapshot"
            )

        for snapshot in snapshots:

            name = snapshot["name"]

            local_id = snapshot["node_id"]

            local_bytes = bytes.fromhex(
                local_id
            )

            seen_contacts = set()

            seen_indices = set()

            node_errors = []

            buckets = snapshot["buckets"]

            if local_id not in expected_nodes:

                node_errors.append(
                    "Unknown local NodeID"
                )

            elif (
                expected_nodes[local_id]["name"]
                != name
            ):

                node_errors.append(
                    "Node name mismatch"
                )

            if local_id in seen_nodes:

                node_errors.append(
                    "Duplicate node snapshot"
                )

            seen_nodes.add(local_id)

            if len(buckets) != 256:

                node_errors.append(
                    "Invalid bucket count"
                )

            if snapshot["bucket_count"] != 256:

                node_errors.append(
                    "Invalid declared bucket count"
                )

            if snapshot["k"] != K_BUCKET_SIZE:

                node_errors.append(
                    "Invalid K parameter"
                )

            if snapshot["alpha"] != ALPHA:

                node_errors.append(
                    "Invalid ALPHA parameter"
                )

            if snapshot["transport_mode"] != "ake":

                node_errors.append(
                    "Invalid transport mode"
                )

            actual_contacts = 0

            node_max_bucket_size = 0

            nonempty_buckets = 0

            for bucket in buckets:

                total_buckets += 1

                index = bucket["index"]

                contacts = bucket["contacts"]

                size = len(contacts)

                actual_contacts += size

                if size > 0:

                    nonempty_buckets += 1

                max_bucket_size = max(
                    max_bucket_size,
                    size,
                )

                node_max_bucket_size = max(
                    node_max_bucket_size,
                    size,
                )

                if not 0 <= index < 256:

                    node_errors.append(
                        f"Invalid bucket index: {index}"
                    )

                if index in seen_indices:

                    node_errors.append(
                        f"Duplicate bucket index: {index}"
                    )

                seen_indices.add(index)

                if bucket["capacity"] != K_BUCKET_SIZE:

                    node_errors.append(
                        f"Bucket {index}: "
                        "invalid capacity"
                    )

                if bucket["size"] != size:

                    node_errors.append(
                        f"Bucket {index}: "
                        "declared size mismatch"
                    )

                if size > K_BUCKET_SIZE:

                    node_errors.append(
                        f"Bucket {index}: "
                        "capacity exceeded"
                    )

                for contact in contacts:

                    peer_id = contact["node_id"]

                    if peer_id == local_id:

                        node_errors.append(
                            "Local NodeID in routing table"
                        )

                        continue

                    if peer_id in seen_contacts:

                        node_errors.append(
                            "Duplicate routing contact: "
                            + peer_id
                        )

                    seen_contacts.add(peer_id)

                    if peer_id not in expected_nodes:

                        node_errors.append(
                            "Unknown experiment participant: "
                            + peer_id
                        )

                    else:

                        expected = expected_nodes[
                            peer_id
                        ]

                        if (
                            contact["host"]
                            != expected["host"]

                            or contact["port"]
                            != expected["port"]
                        ):

                            node_errors.append(
                                "Contact address mismatch: "
                                + peer_id
                            )

                    if (
                        contact["identity_algorithm"]
                        != "ed25519"
                    ):

                        node_errors.append(
                            "Invalid identity algorithm"
                        )

                    expected_index = bucket_index(
                        local_bytes,

                        bytes.fromhex(peer_id),
                    )

                    if expected_index != index:

                        node_errors.append(
                            f"Invalid XOR bucket: "
                            f"actual={index}, "
                            f"expected={expected_index}"
                        )

            if seen_indices != set(range(256)):

                node_errors.append(
                    "Incomplete bucket index set"
                )

            unique_contacts = len(
                seen_contacts
            )

            if snapshot["total_contacts"] != actual_contacts:

                node_errors.append(
                    "Total contact count mismatch"
                )

            if snapshot["unique_contacts"] != unique_contacts:

                node_errors.append(
                    "Unique contact count mismatch"
                )

            if actual_contacts != unique_contacts:

                node_errors.append(
                    "Duplicate contacts detected"
                )

            if snapshot["duplicate_contacts"] != 0:

                node_errors.append(
                    "Declared duplicates detected"
                )

            if snapshot["contains_local_node"]:

                node_errors.append(
                    "Declared local contact detected"
                )

            if (
                set(snapshot["contact_ids"])
                != seen_contacts
            ):

                node_errors.append(
                    "Contact ID list mismatch"
                )

            if (
                snapshot["nonempty_buckets"]
                != nonempty_buckets
            ):

                node_errors.append(
                    "Nonempty bucket count mismatch"
                )

            incomplete = (
                unique_contacts
                < NODE_COUNT - 1
            )

            if incomplete:

                incomplete_nodes += 1

            total_contacts += actual_contacts

            node_results.append({
                "name": name,

                "node_id": local_id,

                "total_contacts": actual_contacts,

                "unique_contacts": unique_contacts,

                "bucket_count": len(buckets),

                "nonempty_buckets": nonempty_buckets,

                "max_bucket_size": node_max_bucket_size,

                "incomplete_routing_table": incomplete,

                "valid": not node_errors,

                "errors": node_errors,
            })

            errors.extend(
                f"{name}: {error}"
                for error in node_errors
            )

        if seen_nodes != set(expected_nodes):

            errors.append(
                "Network participant set mismatch"
            )

        incomplete_ratio = (
            incomplete_nodes / NODE_COUNT
        )

        incomplete_threshold_met = (
            incomplete_ratio >= 0.80
        )

        if not incomplete_threshold_met:

            errors.append(
                "Less than 80% of nodes "
                "have incomplete routing tables"
            )

        valid = not errors

        result = {
            "run_id": self.manifest["run_id"],

            "topology": self.manifest["topology"],

            "node_count": NODE_COUNT,

            "checked_nodes": len(snapshots),

            "checked_buckets": total_buckets,

            "k": K_BUCKET_SIZE,

            "alpha": ALPHA,

            "total_contacts": total_contacts,

            "max_bucket_size": max_bucket_size,

            "incomplete_nodes": incomplete_nodes,

            "full_table_nodes": (
                NODE_COUNT - incomplete_nodes
            ),

            "incomplete_ratio": incomplete_ratio,

            "required_incomplete_ratio": 0.80,

            "incomplete_threshold_met": (
                incomplete_threshold_met
            ),

            "valid": valid,

            "errors": errors,

            "nodes": node_results,
        }

        write_json(
            self.results_dir
            / "routing_validation.json",

            result,
        )

        self.record_event(
            "routing_validation_completed",

            valid=valid,

            checked_nodes=len(snapshots),

            checked_buckets=total_buckets,

            incomplete_ratio=incomplete_ratio,

            errors_count=len(errors),
        )

        print()
        print("=" * 60)
        print("ROUTING TABLE VALIDATION")
        print("=" * 60)

        print(
            f"Checked nodes: {len(snapshots)}"
        )

        print(
            f"Checked buckets: {total_buckets}"
        )

        print(
            f"Total contacts: {total_contacts}"
        )

        print(
            f"Maximum bucket size: {max_bucket_size}"
        )

        print(
            f"Incomplete routing tables: "
            f"{incomplete_nodes}/{NODE_COUNT}"
        )

        print(
            f"Incomplete ratio: "
            f"{incomplete_ratio * 100:.2f}%"
        )

        print(
            f"80% threshold met: "
            f"{incomplete_threshold_met}"
        )

        print(
            f"Validation errors: {len(errors)}"
        )

        print(
            f"Routing validation passed: {valid}"
        )

        for error in errors:

            print(f"  ERROR: {error}")

        return result


    def run_multihop_lookups(
        self,
        required: int = MULTIHOP_REQUIRED_LOOKUPS,
    ) -> dict:
        """Проверяет многопереходный DHT-поиск."""

        if required <= 0:
            raise ValueError(
                "Required lookup count must be positive"
            )

        self.check_all_alive()

        nodes = self.manifest["nodes"]

        rng = random.Random(
            MULTIHOP_RANDOM_SEED
        )

        # Формируем все допустимые пары.
        # Этот перечень доступен только
        # экспериментальному оркестратору.

        pairs = [
            (source, target)

            for source in nodes

            for target in nodes

            if (
                source["node_id"]
                != target["node_id"]
            )
        ]

        rng.shuffle(pairs)

        results = []

        successful = 0

        skipped_known = 0

        skipped_no_contacts = 0

        failed = 0

        started_ns = time.monotonic_ns()

        print()
        print("=" * 60)
        print("MULTIHOP LOOKUP EXPERIMENT")
        print("=" * 60)

        print(
            f"Required successful lookups: {required}"
        )

        for source, target in pairs:

            if successful >= required:
                break

            source_name = source["name"]

            target_id = target["node_id"]

            snapshot = self.get_routing_snapshot(
                source_name
            )

            # Не используем пары, у которых
            # цель уже известна инициатору.

            if target_id in snapshot["contact_ids"]:

                skipped_known += 1

                continue

            if snapshot["total_contacts"] == 0:

                skipped_no_contacts += 1

                continue

            try:

                result = self.lookup(
                    source_name,

                    target_id,
                )

            except (
                TimeoutError,
                RuntimeError,
                OSError,
            ) as exc:

                result = {
                    "ok": False,

                    "found": False,

                    "multihop_confirmed": False,

                    "error_type": (
                        type(exc).__name__
                    ),

                    "error": str(exc),
                }

            # Повторно проверяем состояние,
            # зафиксированное самим рабочим
            # узлом непосредственно перед lookup.

            target_absent = (
                result.get(
                    "target_known_before"
                ) is False
            )

            confirmed = (
                result.get("ok") is True

                and result.get("found") is True

                and target_absent

                and result.get(
                    "multihop_confirmed"
                ) is True

                and result.get(
                    "intermediate_count",
                    0,
                ) >= 1

                and bool(
                    result.get(
                        "target_discovered_via"
                    )
                )
            )

            if confirmed:

                successful += 1

            else:

                failed += 1

            item = {
                "lookup_number": (
                    len(results) + 1
                ),

                "source": source_name,

                "source_node_id": (
                    source["node_id"]
                ),

                "target": target["name"],

                "target_node_id": target_id,

                "target_absent_before": (
                    target_absent
                ),

                "confirmed": confirmed,

                "result": result,
            }

            results.append(item)

            print(
                f"[{len(results):03d}] "
                f"{source_name} -> "
                f"{target['name']}: "
                f"found={result.get('found')} "
                f"unknown={target_absent} "
                f"intermediate="
                f"{result.get('intermediate_count', 0)} "
                f"rpc={result.get('rpc_count', 0)} "
                f"confirmed={confirmed} "
                f"progress={successful}/{required}"
            )

            # Сохраняем результаты после каждой
            # выполненной попытки, включая неудачные.

            write_json(
                self.results_dir
                / "multihop_lookups.json",

                {
                    "run_id": (
                        self.manifest["run_id"]
                    ),

                    "topology": (
                        self.manifest["topology"]
                    ),

                    "required": required,

                    "successful": successful,

                    "failed": failed,

                    "attempts": len(results),

                    "results": results,
                },
            )

        self.check_all_alive()

        finished_ns = time.monotonic_ns()

        elapsed_ms = (
            finished_ns - started_ns
        ) / 1_000_000

        success_rate = (
            successful / len(results)
            if results
            else 0.0
        )

        passed = (
            successful >= required
        )

        summary = {
            "run_id": self.manifest["run_id"],

            "topology": self.manifest["topology"],

            "node_count": NODE_COUNT,

            "k": K_BUCKET_SIZE,

            "alpha": ALPHA,

            "random_seed": MULTIHOP_RANDOM_SEED,

            "required": required,

            "attempts": len(results),

            "successful": successful,

            "failed": failed,

            "success_rate": success_rate,

            "skipped_known_targets": (
                skipped_known
            ),

            "skipped_no_contacts": (
                skipped_no_contacts
            ),

            "duration_ms": elapsed_ms,

            "passed": passed,
        }

        write_json(
            self.results_dir
            / "multihop_summary.json",

            summary,
        )

        write_json(
            self.results_dir
            / "multihop_lookups.json",

            {
                **summary,

                "results": results,
            },
        )

        csv_path = (
            self.results_dir
            / "multihop_lookups.csv"
        )

        fields = [
            "lookup_number",
            "source",
            "target",
            "source_node_id",
            "target_node_id",
            "target_absent_before",
            "found",
            "rpc_count",
            "iterations",
            "timeouts",
            "duration_ms",
            "intermediate_count",
            "confirmed",
        ]

        with csv_path.open(
            "w",

            newline="",

            encoding="utf-8-sig",
        ) as file:

            writer = csv.DictWriter(
                file,

                fieldnames=fields,
            )

            writer.writeheader()

            for item in results:

                result = item["result"]

                writer.writerow({
                    "lookup_number": (
                        item["lookup_number"]
                    ),

                    "source": item["source"],

                    "target": item["target"],

                    "source_node_id": (
                        item["source_node_id"]
                    ),

                    "target_node_id": (
                        item["target_node_id"]
                    ),

                    "target_absent_before": (
                        item["target_absent_before"]
                    ),

                    "found": (
                        result.get("found")
                    ),

                    "rpc_count": (
                        result.get("rpc_count")
                    ),

                    "iterations": (
                        result.get("iterations")
                    ),

                    "timeouts": (
                        result.get("timeouts")
                    ),

                    "duration_ms": (
                        result.get("duration_ms")
                    ),

                    "intermediate_count": (
                        result.get(
                            "intermediate_count"
                        )
                    ),

                    "confirmed": (
                        item["confirmed"]
                    ),
                })

        self.manifest["multihop"] = summary

        write_json(
            self.manifest_path,

            self.manifest,
        )

        self.record_event(
            "multihop_experiment_completed",

            attempts=len(results),

            successful=successful,

            failed=failed,

            passed=passed,
        )

        print()
        print("=" * 60)
        print("MULTIHOP LOOKUP RESULT")
        print("=" * 60)

        print(
            f"Attempts: {len(results)}"
        )

        print(
            f"Successful multihop lookups: "
            f"{successful}"
        )

        print(
            f"Failed attempts: {failed}"
        )

        print(
            f"Skipped known targets: "
            f"{skipped_known}"
        )

        print(
            f"Success rate: "
            f"{success_rate * 100:.2f}%"
        )

        print(
            f"Required lookups: {required}"
        )

        print(
            f"Multihop experiment passed: {passed}"
        )

        return summary


    def request_record_diagnostic(
        self,
        name: str,
        command: str,
        *args: str,
    ) -> dict:
        """Получает и проверяет результат DHT-команды."""

        result = self.request_diagnostic(
            name,
            command,
            *args,
            timeout=60.0,
        )

        node = next(
            item
            for item in self.manifest["nodes"]
            if item["name"] == name
        )

        if result.get("node_id") != node["node_id"]:

            raise RuntimeError(
                f"Diagnostic NodeID mismatch: {name}"
            )

        if args and result.get("key") != args[0]:

            raise RuntimeError(
                f"Diagnostic key mismatch: {name}"
            )

        return result

    def publish_node_record(
        self,
        name: str,
    ) -> dict:

        return self.request_record_diagnostic(
            name,
            "publishrecord",
        )

    def check_local_record(
        self,
        name: str,
        key: str,
    ) -> dict:

        return self.request_record_diagnostic(
            name,
            "localrecord",
            key,
        )

    def find_node_record(
            self,
            name: str,
            key: str,
            *,
            cache_result: bool = True,
    ) -> dict:

        command = (
            "findvalue"
            if cache_result
            else "findvaluenocache"
        )

        return self.request_record_diagnostic(
            name,
            command,
            key,
        )

    def get_alive_node_names(self) -> list[str]:
        """Возвращает имена работающих процессов."""

        return sorted(
            name

            for name, process
            in self.processes.items()

            if process.poll() is None
        )


    def run_bootstrap_failure(self) -> dict:
        """Проверяет работу DHT без bootstrap."""

        self.check_all_alive()

        nodes = self.manifest["nodes"]

        seed_index = self.manifest[
            "seed_indices"
        ][0]

        seed = nodes[seed_index]

        remaining_nodes = [
            node
            for node in nodes
            if node["name"] != seed["name"]
        ]

        publisher = remaining_nodes[0]

        started_ns = time.monotonic_ns()

        report = {
            "run_id": self.manifest["run_id"],

            "topology": self.manifest["topology"],

            "node_count_before": NODE_COUNT,

            "seed": seed["name"],

            "seed_node_id": seed["node_id"],

            "publisher": publisher["name"],

            "passed": False,
        }

        output_path = (
            self.results_dir
            / "bootstrap_failure.json"
        )

        def save_report():

            write_json(
                output_path,
                report,
            )

        print()
        print("=" * 60)
        print("BOOTSTRAP FAILURE EXPERIMENT")
        print("=" * 60)

        try:

            # 1. Публикуем запись до отключения seed.

            publication = self.publish_node_record(
                publisher["name"]
            )

            report["publication"] = publication

            save_report()

            confirmed_ids = set(
                publication.get(
                    "confirmed_nodes",
                    [],
                )
            )

            publication_ok = (
                publication.get("ok") is True

                and publication.get(
                    "signature_valid"
                ) is True

                and publication.get(
                    "fully_replicated"
                ) is True

                and publication.get(
                    "confirmed"
                ) == REPLICATION_FACTOR

                and len(confirmed_ids)
                == REPLICATION_FACTOR
            )

            if not publication_ok:

                raise RuntimeError(
                    "Three replicas were not confirmed"
                )

            key = publication["key"]

            print(
                f"Publisher: {publisher['name']}"
            )

            print(
                f"Confirmed replicas: "
                f"{len(confirmed_ids)}"
            )

            # 2. Проверяем фактическое наличие
            # записи в локальных хранилищах.

            replica_checks = []

            for node in nodes:

                if node["node_id"] not in confirmed_ids:

                    continue

                check = self.check_local_record(
                    node["name"],
                    key,
                )

                replica_checks.append({
                    "name": node["name"],
                    "result": check,
                })

            report["replica_checks"] = (
                replica_checks
            )

            save_report()

            if len(replica_checks) != REPLICATION_FACTOR:

                raise RuntimeError(
                    "Incomplete replica verification"
                )

            for item in replica_checks:

                check = item["result"]

                if not (
                    check.get("ok") is True

                    and check.get("present") is True

                    and check.get("owner_node_id")
                    == publisher["node_id"]

                    and check.get("sequence_number")
                    == publication["sequence_number"]
                ):

                    raise RuntimeError(
                        "Replica verification failed"
                    )

            # 3. Выбираем инициатора FIND_VALUE.
            # Он не должен быть владельцем,
            # seed-узлом или хранителем записи.

            reader = None

            reader_checks = []

            for node in remaining_nodes:

                if (
                    node["name"]
                    == publisher["name"]
                ):

                    continue

                if node["node_id"] in confirmed_ids:

                    continue

                check = self.check_local_record(
                    node["name"],
                    key,
                )

                reader_checks.append({
                    "name": node["name"],
                    "result": check,
                })

                if (
                    check.get("ok") is True

                    and check.get("present") is False
                ):

                    reader = node

                    break

            report["reader_checks"] = reader_checks

            if reader is None:

                raise RuntimeError(
                    "No reader without local record"
                )

            report["reader"] = reader["name"]

            save_report()

            print(
                f"Reader: {reader['name']}"
            )

            # 4. Отключаем bootstrap.

            pids_before = {
                name: process.pid

                for name, process
                in self.processes.items()
            }

            fault_started_ns = time.monotonic_ns()

            self.record_event(
                "bootstrap_failure_injected",

                node=seed["name"],

                node_id=seed["node_id"],

                pid=pids_before[seed["name"]],
            )

            self.stop_node(
                seed["name"]
            )

            stopped_ns = time.monotonic_ns()

            seed_process = self.processes[
                seed["name"]
            ]

            seed_stopped = (
                seed_process.poll() is not None
            )

            alive_after_stop = (
                self.get_alive_node_names()
            )

            report["fault"] = {
                "started_monotonic_ns": (
                    fault_started_ns
                ),

                "stopped_monotonic_ns": (
                    stopped_ns
                ),

                "seed_stopped": seed_stopped,

                "seed_returncode": (
                    seed_process.returncode
                ),

                "alive_nodes": alive_after_stop,

                "alive_count": len(
                    alive_after_stop
                ),
            }

            save_report()

            if not seed_stopped:

                raise RuntimeError(
                    "Bootstrap process is still alive"
                )

            if (
                len(alive_after_stop)
                != NODE_COUNT - 1
            ):

                raise RuntimeError(
                    "Unexpected number of surviving nodes"
                )

            print(
                f"Bootstrap stopped: {seed['name']}"
            )

            print(
                f"Remaining nodes: "
                f"{len(alive_after_stop)}"
            )

            # 5. FIND_NODE после отключения.
            #
            # Выбираем цель среди оставшихся
            # участников, не известную инициатору.

            rng = random.Random(44)

            pairs = [
                (source, target)

                for source in remaining_nodes

                for target in remaining_nodes

                if (
                    source["node_id"]
                    != target["node_id"]
                )
            ]

            rng.shuffle(pairs)

            lookup_attempts = []

            find_node_passed = False

            for source, target in pairs:

                snapshot = (
                    self.get_routing_snapshot(
                        source["name"]
                    )
                )

                if (
                    target["node_id"]
                    in snapshot["contact_ids"]
                ):

                    continue

                result = self.lookup(
                    source["name"],

                    target["node_id"],
                )

                successful = (
                    result.get("ok") is True

                    and result.get("found") is True

                    and result.get(
                        "target_known_before"
                    ) is False

                    and result.get(
                        "multihop_confirmed"
                    ) is True
                )

                lookup_attempts.append({
                    "source": source["name"],

                    "target": target["name"],

                    "successful": successful,

                    "result": result,
                })

                report["find_node_attempts"] = (
                    lookup_attempts
                )

                save_report()

                if successful:

                    find_node_passed = True

                    break

            report["find_node_passed"] = (
                find_node_passed
            )

            print(
                f"FIND_NODE without bootstrap: "
                f"{find_node_passed}"
            )

            # 6. Проверяем отсутствие записи
            # у читателя непосредственно
            # перед FIND_VALUE.

            before = self.check_local_record(
                reader["name"],
                key,
            )

            report["reader_local_before"] = before

            if not (
                before.get("ok") is True

                and before.get("present") is False
            ):

                raise RuntimeError(
                    "Reader already contains the record"
                )

            # Фиксируем начало участка журнала,
            # относящегося к текущему FIND_VALUE.

            log_path = Path(
                reader["log_file"]
            )

            with log_path.open("rb") as log_file:

                log_file.seek(0, os.SEEK_END)

                log_offset = log_file.tell()

                value_result = (
                    self.find_node_record(
                        reader["name"],
                        key,
                    )
                )

                log_file.seek(log_offset)

                new_log = log_file.read().decode(
                    "utf-8",
                    errors="replace",
                )

            # 7. Проверяем подтверждение реального
            # сетевого FIND_VALUE.

            network_events = []

            alive_ids = {
                node["node_id"]

                for node in remaining_nodes
            }

            for line in new_log.splitlines():

                if (
                    "event=dht_find_value " in line

                    and f"key={key}" in line

                    and "found=True" in line

                    and any(
                        f"peer_node_id={node_id}"
                        in line

                        for node_id in alive_ids

                        if node_id != reader["node_id"]
                    )
                ):

                    network_events.append(line)

            report["find_value"] = value_result

            report["find_value_network_events"] = (
                network_events
            )

            find_value_passed = (
                value_result.get("ok") is True

                and value_result.get("found") is True

                and value_result.get(
                    "signature_valid"
                ) is True

                and value_result.get(
                    "local_record_before"
                ) is False

                and value_result.get(
                    "network_lookup_confirmed"
                ) is True

                and value_result.get(
                    "owner_node_id"
                ) == publisher["node_id"]

                and value_result.get(
                    "sequence_number",
                    -1,
                ) >= publication["sequence_number"]

                and bool(network_events)
            )

            report["find_value_passed"] = (
                find_value_passed
            )

            # 8. Проверяем, что оставшиеся
            # процессы не перезапускались.

            expected_alive = {
                node["name"]

                for node in remaining_nodes
            }

            actual_alive = set(
                self.get_alive_node_names()
            )

            same_processes = (
                actual_alive == expected_alive

                and all(
                    self.processes[name].pid
                    == pids_before[name]

                    for name in expected_alive
                )
            )

            report["same_surviving_processes"] = (
                same_processes
            )

            report["node_count_after"] = len(
                actual_alive
            )

            report["seed_remains_stopped"] = (
                seed_process.poll() is not None
            )

            report["passed"] = (
                find_node_passed

                and find_value_passed

                and same_processes

                and report["seed_remains_stopped"]
            )

            print(
                f"FIND_VALUE without bootstrap: "
                f"{find_value_passed}"
            )

            print(
                f"Same surviving processes: "
                f"{same_processes}"
            )

            print(
                f"Network FIND_VALUE confirmations: "
                f"{len(network_events)}"
            )

        except Exception as exc:

            report["passed"] = False

            report["error_type"] = (
                type(exc).__name__
            )

            report["error"] = str(exc)

            print(
                f"Bootstrap experiment error: {exc}"
            )

        finally:

            report["duration_ms"] = (
                time.monotonic_ns()
                - started_ns
            ) / 1_000_000

            save_report()

            self.record_event(
                "bootstrap_failure_completed",

                seed=seed["name"],

                passed=report["passed"],
            )

        print()
        print("=" * 60)
        print("BOOTSTRAP FAILURE RESULT")
        print("=" * 60)

        print(
            f"Experiment passed: "
            f"{report['passed']}"
        )

        return report


    def crash_node(
        self,
        name: str,
        reason: str,
    ) -> dict:
        """Имитирует внезапный отказ процесса."""

        process = self.processes.get(name)

        if process is None:
            raise ValueError(
                f"Unknown node: {name}"
            )

        if process.poll() is not None:
            raise RuntimeError(
                f"Node is already stopped: {name}"
            )

        started_ns = time.monotonic_ns()

        self.record_event(
            "node_crash_started",
            node=name,
            pid=process.pid,
            reason=reason,
        )

        process.kill()

        process.wait(timeout=10)

        finished_ns = time.monotonic_ns()

        if process.stdin is not None:
            process.stdin.close()

        result = {
            "node": name,
            "pid": process.pid,
            "reason": reason,
            "method": "process_kill",
            "returncode": process.returncode,
            "stopped": process.poll() is not None,

            "started_monotonic_ns": started_ns,

            "finished_monotonic_ns": finished_ns,

            "duration_ms": (
                finished_ns - started_ns
            ) / 1_000_000,
        }

        self.record_event(
            "node_crash_completed",
            **result,
        )

        print(
            f"[CRASHED] {name}: "
            f"reason={reason} "
            f"code={process.returncode}"
        )

        return result


    def run_storage_failure(self) -> dict:
        """Проверяет доступность записи после отказа хранителя."""

        self.check_all_alive()

        nodes = self.manifest["nodes"]

        seed_indices = set(
            self.manifest["seed_indices"]
        )

        seed_ids = {
            nodes[index]["node_id"]

            for index in seed_indices
        }

        publisher = next(
            node

            for node in nodes

            if node["node_id"] not in seed_ids
        )

        started_ns = time.monotonic_ns()

        report = {
            "run_id": self.manifest["run_id"],
            "topology": self.manifest["topology"],
            "node_count_before": NODE_COUNT,
            "publisher": publisher["name"],
            "passed": False,
        }

        output_path = (
            self.results_dir
            / "storage_failure.json"
        )

        def save_report():

            write_json(
                output_path,
                report,
            )

        def require(condition, message):

            if not condition:

                raise RuntimeError(message)

        print()
        print("=" * 60)
        print("DHT STORAGE FAILURE EXPERIMENT")
        print("=" * 60)

        try:

            # 1. Публикация подписанной записи.

            publication = self.publish_node_record(
                publisher["name"]
            )

            report["publication"] = publication

            save_report()

            confirmed_ids = set(
                publication.get(
                    "confirmed_nodes",
                    [],
                )
            )

            require(
                publication.get("ok") is True

                and publication.get(
                    "signature_valid"
                ) is True

                and publication.get(
                    "fully_replicated"
                ) is True

                and publication.get(
                    "confirmed"
                ) == REPLICATION_FACTOR

                and len(confirmed_ids)
                == REPLICATION_FACTOR,

                "Three replicas were not confirmed",
            )

            key = publication["key"]

            sequence = publication[
                "sequence_number"
            ]

            holders = [
                node

                for node in nodes

                if node["node_id"]
                in confirmed_ids
            ]

            require(
                len(holders)
                == REPLICATION_FACTOR,

                "Unknown replica holders",
            )

            report["holders_before"] = [
                node["name"]

                for node in holders
            ]

            print(
                f"Publisher: {publisher['name']}"
            )

            print(
                "Replica holders: "
                + ", ".join(
                    report["holders_before"]
                )
            )

            # 2. Подтверждаем наличие всех реплик.

            checks_before = []

            for holder in holders:

                check = self.check_local_record(
                    holder["name"],
                    key,
                )

                checks_before.append({
                    "name": holder["name"],
                    "result": check,
                })

                report["replica_checks_before"] = (
                    checks_before
                )

                save_report()

                require(
                    check.get("ok") is True

                    and check.get("present") is True

                    and check.get("owner_node_id")
                    == publisher["node_id"]

                    and check.get("sequence_number")
                    == sequence,

                    "Initial replica check failed",
                )

            # 3. Выбираем хранителя для отключения.
            # Seed и владелец записи исключаются.

            victim = next(
                (
                    holder

                    for holder in holders

                    if holder["node_id"]
                    not in seed_ids

                    and holder["node_id"]
                    != publisher["node_id"]
                ),

                None,
            )

            require(
                victim is not None,

                "No eligible replica holder",
            )

            report["failed_holder"] = (
                victim["name"]
            )

            report["failed_holder_node_id"] = (
                victim["node_id"]
            )

            # 4. Выбираем читателя,
            # который не хранит запись.

            readers = [
                node

                for node in nodes

                if node["node_id"]
                not in confirmed_ids

                and node["node_id"]
                not in seed_ids

                and node["node_id"]
                != publisher["node_id"]
            ]

            reader = None

            reader_checks = []

            for candidate in readers:

                check = self.check_local_record(
                    candidate["name"],
                    key,
                )

                reader_checks.append({
                    "name": candidate["name"],
                    "result": check,
                })

                report["reader_checks"] = (
                    reader_checks
                )

                if (
                    check.get("ok") is True

                    and check.get("present") is False
                ):

                    reader = candidate

                    break

            require(
                reader is not None,

                "No reader without local record",
            )

            report["reader"] = reader["name"]

            pids_before = {
                name: process.pid

                for name, process
                in self.processes.items()
            }

            save_report()

            print(
                f"Reader: {reader['name']}"
            )

            # 5. Внезапно отключаем хранителя.

            fault = self.crash_node(
                victim["name"],

                reason="dht_replica_holder_failure",
            )

            report["fault"] = fault

            save_report()

            require(
                fault["stopped"],

                "Replica holder is still running",
            )

            expected_alive = {
                node["name"]

                for node in nodes

                if node["name"]
                != victim["name"]
            }

            require(
                set(self.get_alive_node_names())
                == expected_alive,

                "Unexpected process failure",
            )

            # 6. Проверяем две оставшиеся
            # первоначальные реплики.

            surviving_holders = [
                holder

                for holder in holders

                if holder["name"]
                != victim["name"]
            ]

            report["surviving_holders"] = [
                holder["name"]

                for holder in surviving_holders
            ]

            checks_after = []

            for holder in surviving_holders:

                check = self.check_local_record(
                    holder["name"],
                    key,
                )

                checks_after.append({
                    "name": holder["name"],
                    "result": check,
                })

                report["replica_checks_after"] = (
                    checks_after
                )

                save_report()

                require(
                    check.get("ok") is True

                    and check.get("present") is True

                    and check.get("owner_node_id")
                    == publisher["node_id"]

                    and check.get(
                        "sequence_number",
                        -1,
                    ) >= sequence,

                    "Surviving replica is unavailable",
                )

            print(
                f"Surviving original replicas: "
                f"{len(surviving_holders)}"
            )

            # 7. Проверяем локальное хранилище
            # читателя непосредственно перед поиском.

            local_before = self.check_local_record(
                reader["name"],
                key,
            )

            report["reader_local_before"] = (
                local_before
            )

            require(
                local_before.get("ok") is True

                and local_before.get(
                    "present"
                ) is False,

                "Reader already contains the record",
            )

            # 8. Выполняем FIND_VALUE.
            # Проверяем только новый участок журнала.

            log_path = Path(
                reader["log_file"]
            )

            lookup_started_ns = (
                time.monotonic_ns()
            )

            with log_path.open("rb") as log_file:

                log_file.seek(0, os.SEEK_END)

                log_offset = log_file.tell()

                value_result = (
                    self.find_node_record(
                        reader["name"],
                        key,
                        cache_result=False,
                    )
                )

                log_file.seek(log_offset)

                new_log = log_file.read().decode(
                    "utf-8",

                    errors="replace",
                )

            lookup_finished_ns = (
                time.monotonic_ns()
            )

            report["find_value"] = value_result

            surviving_holder_ids = {
                holder["node_id"]

                for holder
                in surviving_holders
            }

            network_events = []

            responding_holders = set()

            for line in new_log.splitlines():

                if (
                    "event=dht_find_value "
                    not in line

                    or f"key={key}" not in line

                    or "found=True" not in line
                ):

                    continue

                for holder_id in surviving_holder_ids:

                    if (
                        f"peer_node_id={holder_id}"
                        in line
                    ):

                        responding_holders.add(
                            holder_id
                        )

                        network_events.append(
                            line
                        )

                        break

            report["find_value_network_events"] = (
                network_events
            )

            report["responding_holders"] = [
                holder["name"]

                for holder in surviving_holders

                if holder["node_id"]
                in responding_holders
            ]

            find_value_passed = (
                value_result.get("ok") is True

                and value_result.get(
                    "found"
                ) is True

                and value_result.get(
                    "signature_valid"
                ) is True

                and value_result.get(
                    "local_record_before"
                ) is False

                and value_result.get(
                    "network_lookup_confirmed"
                ) is True

                and value_result.get(
                    "owner_node_id"
                ) == publisher["node_id"]

                and value_result.get(
                    "sequence_number",
                    -1,
                ) >= sequence

                and value_result.get(
                "cache_result"
                ) is False

                and bool(responding_holders)
            )

            report["find_value_passed"] = (
                find_value_passed
            )

            report["lookup_started_monotonic_ns"] = (
                lookup_started_ns
            )

            report["lookup_finished_monotonic_ns"] = (
                lookup_finished_ns
            )

            report["fault_to_lookup_result_ms"] = (
                (
                    lookup_finished_ns

                    - fault[
                        "finished_monotonic_ns"
                    ]
                ) / 1_000_000
            )

            recovery = self.wait_for_replica_recovery(
                key=key,

                owner_node_id=publisher["node_id"],

                sequence_number=sequence,

                original_holder_ids=confirmed_ids,

                failed_holder_name=victim["name"],

                reader_name=reader["name"],

                fault_finished_ns=fault[
                    "finished_monotonic_ns"
                ],
            )

            report["replica_recovery"] = {
                key: value

                for key, value in recovery.items()

                if key != "observations"
            }

            report["replication_restored"] = (
                recovery["restored"]
            )

            save_report()

            # 9. Проверяем неизменность процессов.

            actual_alive = set(
                self.get_alive_node_names()
            )

            same_processes = (
                actual_alive == expected_alive

                and all(
                    self.processes[name].pid
                    == pids_before[name]

                    for name in expected_alive
                )
            )

            report["same_surviving_processes"] = (
                same_processes
            )

            report["failed_holder_remains_stopped"] = (
                self.processes[
                    victim["name"]
                ].poll() is not None
            )

            report["node_count_after"] = (
                len(actual_alive)
            )

            report["availability_passed"] = (
                    find_value_passed

                    and same_processes

                    and report[
                        "failed_holder_remains_stopped"
                    ]
            )

            report["passed"] = (
                    report["availability_passed"]

                    and report["replication_restored"]
            )

            print(
                f"FIND_VALUE after holder failure: "
                f"{find_value_passed}"
            )

            print(
                "Responding original replicas: "
                + ", ".join(
                    report["responding_holders"]
                )
            )

            print(
                f"Lookup duration: "
                f"{value_result.get('duration_ms')} ms"
            )

            print(
                f"Same surviving processes: "
                f"{same_processes}"
            )

        except Exception as exc:

            report["passed"] = False

            report["error_type"] = (
                type(exc).__name__
            )

            report["error"] = str(exc)

            print(
                f"Storage experiment error: {exc}"
            )

        finally:

            report["duration_ms"] = (
                time.monotonic_ns()
                - started_ns
            ) / 1_000_000

            save_report()

            self.record_event(
                "storage_failure_completed",

                passed=report["passed"],

                failed_holder=report.get(
                    "failed_holder"
                ),
            )

        print()
        print("=" * 60)
        print("DHT STORAGE FAILURE RESULT")
        print("=" * 60)

        print(
            f"Experiment passed: "
            f"{report['passed']}"
        )

        return report



    def wait_for_replica_recovery(
        self,
        *,
        key: str,
        owner_node_id: str,
        sequence_number: int,
        original_holder_ids: set[str],
        failed_holder_name: str,
        reader_name: str,
        fault_finished_ns: int,
    ) -> dict:
        """Проверяет восстановление числа реплик."""

        deadline = (
            time.monotonic()
            + REPLICA_RECOVERY_TIMEOUT_SECONDS
        )

        nodes = self.manifest["nodes"]

        observations = []

        restored = False

        active_holders = []

        new_holders = []

        recovery_ms = None

        print()
        print("=" * 60)
        print("DHT REPLICA RECOVERY")
        print("=" * 60)

        while time.monotonic() < deadline:

            active_holders = []

            new_holders = []

            checks = []

            alive_names = set(
                self.get_alive_node_names()
            )

            for node in nodes:

                name = node["name"]

                # Исключаем отключённого хранителя
                # и читателя, получившего кеш.

                # Читатель не создаёт кеш при поиске.
                # Поэтому он может стать полноценным
                # хранителем через автоматический STORE.

                if name == failed_holder_name:
                    continue

                if name not in alive_names:

                    continue

                # Владелец записи не считается
                # независимым хранителем.

                if node["node_id"] == owner_node_id:

                    continue

                check = self.check_local_record(
                    name,
                    key,
                )

                valid_record = (
                    check.get("ok") is True

                    and check.get("present") is True

                    and check.get("owner_node_id")
                    == owner_node_id

                    and check.get(
                        "sequence_number",
                        -1,
                    ) >= sequence_number
                )

                checks.append({
                    "name": name,

                    "valid_record": valid_record,

                    "result": check,
                })

                if not valid_record:

                    continue

                active_holders.append(name)

                if (
                    node["node_id"]
                    not in original_holder_ids
                ):

                    new_holders.append(name)

            observed_ns = time.monotonic_ns()

            observation = {
                "monotonic_ns": observed_ns,

                "elapsed_after_failure_ms": (
                    observed_ns - fault_finished_ns
                ) / 1_000_000,

                "active_holders": active_holders,

                "new_holders": new_holders,

                "replica_count": len(
                    active_holders
                ),

                "checks": checks,
            }

            observations.append(observation)

            restored = (
                len(active_holders)
                >= REPLICATION_FACTOR

                and bool(new_holders)
            )

            print(
                f"Recovery observation "
                f"{len(observations)}: "
                f"replicas={len(active_holders)} "
                f"new_holders={new_holders} "
                f"restored={restored}"
            )

            if restored:

                recovery_ms = (
                    observed_ns - fault_finished_ns
                ) / 1_000_000

                break

            time.sleep(
                REPLICA_RECOVERY_POLL_SECONDS
            )

        result = {
            "run_id": self.manifest["run_id"],

            "topology": self.manifest["topology"],

            "key": key,

            "required_replicas": (
                REPLICATION_FACTOR
            ),

            "active_replicas": len(
                active_holders
            ),

            "active_holders": active_holders,

            "new_holders": new_holders,

            "excluded_reader": None,

            "reader": reader_name,

            "reader_cache_disabled": True,

            "failed_holder": failed_holder_name,

            "restored": restored,

            "recovery_ms": recovery_ms,

            "timeout_seconds": (
                REPLICA_RECOVERY_TIMEOUT_SECONDS
            ),

            "observations": observations,
        }

        write_json(
            self.results_dir
            / "replica_recovery.json",

            result,
        )

        self.record_event(
            "replica_recovery_completed",

            restored=restored,

            active_replicas=len(
                active_holders
            ),

            recovery_ms=recovery_ms,
        )

        print()
        print(
            f"Active replicas: "
            f"{len(active_holders)}"
        )

        print(
            f"New holders: {new_holders}"
        )

        print(
            f"Replication restored: {restored}"
        )

        print(
            f"Recovery time: {recovery_ms} ms"
        )

        return result


    def select_lookup_failure_case(self) -> dict:
        """Выбирает цель и кандидата для отказа."""

        nodes = self.manifest["nodes"]

        seed_ids = {
            nodes[index]["node_id"]

            for index in self.manifest["seed_indices"]
        }

        nodes_by_id = {
            node["node_id"]: node

            for node in nodes
        }

        snapshots = (
            self.get_all_routing_snapshots()
        )

        rng = random.Random(45)

        pairs = [
            (snapshot, target)

            for snapshot in snapshots

            for target in nodes

            if (
                snapshot["node_id"]
                != target["node_id"]

                and target["node_id"]
                not in snapshot["contact_ids"]

                and snapshot["node_id"]
                not in seed_ids

                and target["node_id"]
                not in seed_ids
            )
        ]

        rng.shuffle(pairs)

        for snapshot, target in pairs:

            target_number = int(
                target["node_id"],
                16,
            )

            # Воспроизводим порядок кандидатов
            # по XOR-расстоянию.

            closest = sorted(
                snapshot["contact_ids"],

                key=lambda node_id: (
                    int(node_id, 16)
                    ^ target_number
                ),
            )[:K_BUCKET_SIZE]

            first_batch = closest[:ALPHA]

            # Для отказного эксперимента нужны
            # несколько первоначальных кандидатов.

            if len(first_batch) < 2:

                continue

            eligible = [
                node_id

                for node_id in first_batch

                if (
                    node_id not in seed_ids

                    and node_id != target["node_id"]

                    and node_id != snapshot["node_id"]

                    and node_id in nodes_by_id
                )
            ]

            if not eligible:

                continue

            victim_id = eligible[0]

            source = nodes_by_id[
                snapshot["node_id"]
            ]

            victim = nodes_by_id[
                victim_id
            ]

            return {
                "source": source,

                "target": target,

                "victim": victim,

                "initial_contact_ids": closest,

                "first_batch_ids": first_batch,

                "target_known_before": False,
            }

        raise RuntimeError(
            "No suitable lookup failure case"
        )


    def run_lookup_failure(self) -> dict:
        """Проверяет lookup при внезапном отказе кандидата."""

        self.check_all_alive()

        started_ns = time.monotonic_ns()

        report = {
            "run_id": self.manifest["run_id"],

            "topology": self.manifest["topology"],

            "node_count_before": NODE_COUNT,

            "random_seed": 45,

            "passed": False,
        }

        output_path = (
            self.results_dir
            / "lookup_failure.json"
        )

        def save_report():

            write_json(
                output_path,
                report,
            )

        print()
        print("=" * 60)
        print("LOOKUP CANDIDATE FAILURE")
        print("=" * 60)

        try:

            # 1. Выбираем участников.

            case = self.select_lookup_failure_case()

            source = case["source"]

            target = case["target"]

            victim = case["victim"]

            request_id = uuid4().hex

            report.update({
                "source": source["name"],

                "source_node_id": (
                    source["node_id"]
                ),

                "target": target["name"],

                "target_node_id": (
                    target["node_id"]
                ),

                "victim": victim["name"],

                "victim_node_id": (
                    victim["node_id"]
                ),

                "request_id": request_id,

                "initial_contact_ids": (
                    case["initial_contact_ids"]
                ),

                "first_batch_ids": (
                    case["first_batch_ids"]
                ),
            })

            save_report()

            print(
                f"Source: {source['name']}"
            )

            print(
                f"Target: {target['name']}"
            )

            print(
                f"Failure candidate: "
                f"{victim['name']}"
            )

            # 2. Определяем пути синхронизации.

            fault_dir = (
                Path(source["state_dir"])

                / "experiment_control"

                / request_id
            )

            ready_path = (
                fault_dir
                / "lookup_fault_ready.json"
            )

            release_path = (
                fault_dir
                / "lookup_fault_release.json"
            )

            pids_before = {
                name: process.pid

                for name, process
                in self.processes.items()
            }

            fault = None

            ready = None

            # 3. Этот callback выполняется
            # во время ожидания JSON-ответа.

            def monitor_fault():

                nonlocal fault

                nonlocal ready

                if fault is not None:

                    return

                if not ready_path.exists():

                    return

                ready = json.loads(
                    ready_path.read_text(
                        encoding="utf-8"
                    )
                )

                if not (
                    ready.get("request_id")
                    == request_id

                    and ready.get(
                        "initiator_node_id"
                    ) == source["node_id"]

                    and ready.get(
                        "target_node_id"
                    ) == target["node_id"]

                    and ready.get(
                        "victim_node_id"
                    ) == victim["node_id"]

                    and ready.get(
                        "victim_ping_ok"
                    ) is True
                ):

                    raise RuntimeError(
                        "Invalid lookup READY signal"
                    )

                report["ready"] = ready

                save_report()

                self.record_event(
                    "lookup_fault_ready",

                    source=source["name"],

                    target=target["name"],

                    victim=victim["name"],

                    request_id=request_id,
                )

                print(
                    "Lookup is running: "
                    "candidate confirmed alive"
                )

                # 4. Отключаем процесс только
                # после получения READY.

                fault = self.crash_node(
                    victim["name"],

                    reason=(
                        "lookup_candidate_failure"
                    ),
                )

                report["fault"] = fault

                save_report()

                if not fault["stopped"]:

                    raise RuntimeError(
                        "Candidate is still alive"
                    )

                # 5. Разрешаем продолжение
                # настоящего FIND_NODE.

                release = {
                    "request_id": request_id,

                    "victim_node_id": (
                        victim["node_id"]
                    ),

                    "victim_stopped": True,

                    "released_monotonic_ns": (
                        time.monotonic_ns()
                    ),
                }

                temporary = (
                    release_path.with_suffix(
                        ".tmp"
                    )
                )

                temporary.write_text(
                    json.dumps(release),

                    encoding="utf-8",
                )

                temporary.replace(
                    release_path
                )

                report["release"] = release

                save_report()

                print(
                    "Candidate stopped: "
                    "lookup released"
                )

            # 6. Запускаем диагностический lookup.

            result = self.request_diagnostic(
                source["name"],

                "lookupfault",

                target["node_id"],

                victim["node_id"],

                timeout=60.0,

                request_id=request_id,

                on_wait=monitor_fault,
            )

            report["lookup"] = result

            save_report()

            # 7. Проверяем порядок событий.

            timing_valid = False

            if (
                ready is not None

                and fault is not None

                and result.get(
                    "fault_released_monotonic_ns"
                ) is not None
            ):

                timing_valid = (
                    result[
                        "started_monotonic_ns"
                    ]

                    <= ready[
                        "ready_monotonic_ns"
                    ]

                    <= fault[
                        "started_monotonic_ns"
                    ]

                    <= fault[
                        "finished_monotonic_ns"
                    ]

                    <= result[
                        "fault_released_monotonic_ns"
                    ]

                    <= result[
                        "finished_monotonic_ns"
                    ]
                )

            report["timing_valid"] = timing_valid

            # 8. Проверяем фактическую ошибку
            # выбранного кандидата в трассе.

            victim_failures = [
                event

                for event
                in result.get("trace", [])

                if (
                    event["peer_node_id"]
                    == victim["node_id"]

                    and event["status"] in (
                        "error",

                        "timeout_or_connection_error",
                    )
                )
            ]

            report["victim_failure_events"] = (
                victim_failures
            )

            report["victim_failure_observed"] = (
                bool(victim_failures)
            )

            # 9. Проверяем сохранение остальных
            # процессов без перезапуска.

            expected_alive = {
                name

                for name in pids_before

                if name != victim["name"]
            }

            actual_alive = set(
                self.get_alive_node_names()
            )

            same_processes = (
                actual_alive == expected_alive

                and all(
                    self.processes[name].pid
                    == pids_before[name]

                    for name in expected_alive
                )
            )

            report["same_surviving_processes"] = (
                same_processes
            )

            report["node_count_after"] = (
                len(actual_alive)
            )

            report["victim_remains_stopped"] = (
                self.processes[
                    victim["name"]
                ].poll() is not None
            )

            report["target_found"] = (
                result.get("found") is True
            )

            report["target_absent_before"] = (
                result.get(
                    "target_known_before"
                ) is False
            )

            # 10. Итоговый критерий успешности.

            report["passed"] = (
                result.get("ok") is True

                and result.get("passed") is True

                and result.get(
                    "initiator_node_id"
                ) == source["node_id"]

                and result.get(
                    "target_node_id"
                ) == target["node_id"]

                and result.get(
                    "victim_node_id"
                ) == victim["node_id"]

                and timing_valid

                and bool(victim_failures)

                and same_processes

                and report[
                    "victim_remains_stopped"
                ]

                and report["target_found"]

                and report[
                    "target_absent_before"
                ]
            )

            if fault is not None:

                report["fault_to_result_ms"] = (
                    (
                        result[
                            "finished_monotonic_ns"
                        ]

                        - fault[
                            "finished_monotonic_ns"
                        ]
                    ) / 1_000_000
                )

            print()
            print(
                f"Target found: "
                f"{report['target_found']}"
            )

            print(
                f"Target absent before lookup: "
                f"{report['target_absent_before']}"
            )

            print(
                f"Candidate failure observed: "
                f"{bool(victim_failures)}"
            )

            print(
                f"Event timing valid: "
                f"{timing_valid}"
            )

            print(
                f"RPC: {result.get('rpc_count')}"
            )

            print(
                f"Iterations: "
                f"{result.get('iterations')}"
            )

            print(
                f"Lookup duration: "
                f"{result.get('duration_ms')} ms"
            )

            print(
                f"Same surviving processes: "
                f"{same_processes}"
            )

        except Exception as exc:

            report["passed"] = False

            report["error_type"] = (
                type(exc).__name__
            )

            report["error"] = str(exc)

            print(
                f"Lookup failure experiment error: "
                f"{exc}"
            )

        finally:

            report["duration_ms"] = (
                time.monotonic_ns()
                - started_ns
            ) / 1_000_000

            save_report()

            self.record_event(
                "lookup_failure_completed",

                passed=report["passed"],

                victim=report.get("victim"),
            )

        print()
        print("=" * 60)
        print("LOOKUP FAILURE RESULT")
        print("=" * 60)

        print(
            f"Experiment passed: "
            f"{report['passed']}"
        )

        return report

    def get_pool_info(
        self,
        source_name: str,
        destination_id: str,
    ) -> dict:

        result = self.request_diagnostic(
            source_name,
            "poolinfo",
            destination_id,
        )

        if result.get("ok") is not True:
            raise RuntimeError(
                f"Pool diagnostic failed: {result}"
            )

        if (
            result.get("destination_node_id")
            != destination_id
        ):
            raise RuntimeError(
                "Pool destination mismatch"
            )

        return result

    def wait_for_secure_pool(
        self,
        source_name: str,
        destination_id: str,
        *,
        timeout: float,
        excluded_relay_id: str | None = None,
        excluded_tunnel_id: str | None = None,
    ) -> dict:

        deadline = time.monotonic() + timeout

        observations = []

        while time.monotonic() < deadline:

            status = self.get_pool_info(
                source_name,
                destination_id,
            )

            valid_tunnels = []

            for tunnel in status["tunnels"]:

                route = tunnel["route"]

                valid = (
                    tunnel["active"] is True

                    and tunnel["e2e_established"]
                    is True

                    and tunnel["relay_count"] >= 3

                    and tunnel["hop_count"]
                    == tunnel["relay_count"] + 1

                    and len(route)
                    == tunnel["relay_count"] + 2

                    and len(set(route)) == len(route)

                    and route[0]
                    == status["node_id"]

                    and route[-1]
                    == destination_id

                    and tunnel["relay_node_ids"]
                    == route[1:-1]

                    and tunnel["remaining_ttl"] > 0

                    and excluded_relay_id
                    not in route

                    and tunnel["tunnel_id"]
                    != excluded_tunnel_id
                )

                if valid:
                    valid_tunnels.append(tunnel)

            observation = {
                "monotonic_ns": time.monotonic_ns(),

                "active_count": status["active_count"],

                "valid_count": len(valid_tunnels),

                "status": status,

                "valid_tunnels": valid_tunnels,
            }

            observations.append(observation)

            print(
                f"Pool observation "
                f"{len(observations)}: "
                f"active={status['active_count']} "
                f"valid={len(valid_tunnels)} "
                f"refilling={status['refilling']}"
            )

            ready = (
                len({
                    tunnel["tunnel_id"]
                    for tunnel in valid_tunnels
                }) >= 3

                and status["is_ready"] is True
            )

            result = {
                "ready": ready,

                "status": status,

                "valid_tunnels": valid_tunnels,

                "observations": observations,

                "observed_monotonic_ns": (
                    observation["monotonic_ns"]
                ),
            }

            filename = (
                "pool_recovery_observations.json"

                if excluded_relay_id is not None

                else "pool_initial_observations.json"
            )

            write_json(
                self.results_dir / filename,
                result,
            )

            if ready:
                return result

            time.sleep(TUNNEL_POLL_SECONDS)

        raise TimeoutError(
            "Secure tunnel pool readiness timeout"
        )

    def send_verified_test_message(
        self,
        source: dict,
        destination: dict,
        tunnel: dict,
    ) -> dict:

        message_id = uuid4().hex

        tunnel_id = tunnel["tunnel_id"]

        log_path = Path(source["log_file"])

        started_ns = time.monotonic_ns()

        with log_path.open("rb") as log_file:

            log_file.seek(0, os.SEEK_END)

            offset = log_file.tell()

            sent = self.request_diagnostic(
                source["name"],
                "sendtest",
                tunnel_id,
                message_id,
                timeout=60.0,
            )

            log_file.seek(offset)

            new_log = log_file.read().decode(
                "utf-8",
                errors="replace",
            )

        received = self.request_diagnostic(
            destination["name"],
            "messagecheck",
            source["node_id"],
            message_id,
        )

        ack_events = [
            line

            for line in new_log.splitlines()

            if (
                "event=app_message_acknowledged "
                in line

                and f"message_id={message_id}"
                in line

                and f"tunnel_id={tunnel_id}"
                in line
            )
        ]

        passed = (
            sent.get("ok") is True

            and sent.get("acknowledged") is True

            and sent.get("ack_message_id")
            == message_id

            and sent.get("node_id")
            == source["node_id"]

            and sent.get("ack_sender_node_id")
            == destination["node_id"]

            and sent.get("ack_recipient_node_id")
            == source["node_id"]

            and received.get("ok") is True

            and received.get("present") is True

            and received.get("delivered") is True

            and received.get("content_matches")
            is True

            and received.get("message_id")
            == message_id

            and received.get("sender_node_id")
            == source["node_id"]

            and received.get("recipient_node_id")
            == destination["node_id"]

            and received.get("content_sha256")
            == sent.get("content_sha256")

            and bool(ack_events)
        )

        finished_ns = time.monotonic_ns()

        return {
            "message_id": message_id,

            "tunnel_id": tunnel_id,

            "route": tunnel["route"],

            "sent": sent,

            "received": received,

            "ack_events": ack_events,

            "started_monotonic_ns": started_ns,

            "finished_monotonic_ns": finished_ns,

            "duration_ms": (
                finished_ns - started_ns
            ) / 1_000_000,

            "passed": passed,
        }


    def run_relay_failure(self) -> dict:
        """Проверяет восстановление после отказа relay."""

        self.check_all_alive()

        nodes = self.manifest["nodes"]

        nodes_by_id = {
            node["node_id"]: node

            for node in nodes
        }

        seed_ids = {
            nodes[index]["node_id"]

            for index in self.manifest["seed_indices"]
        }

        endpoints = [
            node

            for node in nodes

            if node["node_id"] not in seed_ids
        ]

        source = endpoints[0]

        destination = endpoints[-1]

        started_ns = time.monotonic_ns()

        report = {
            "run_id": self.manifest["run_id"],

            "topology": self.manifest["topology"],

            "source": source["name"],

            "destination": destination["name"],

            "node_count_before": NODE_COUNT,

            "passed": False,
        }

        output_path = (
            self.results_dir
            / "relay_failure.json"
        )

        def save_report():

            write_json(
                output_path,
                report,
            )

        def require(condition, message):

            if not condition:

                raise RuntimeError(message)

        print()
        print("=" * 60)
        print("ACTIVE RELAY FAILURE EXPERIMENT")
        print("=" * 60)

        try:

            # 1. Регистрируем пул.

            registration = self.request_diagnostic(
                source["name"],

                "poolcreate",

                destination["node_id"],
            )

            report["registration"] = registration

            save_report()

            require(
                registration.get("ok") is True

                and registration.get("registered")
                is True

                and registration.get("target_size")
                == 3,

                "Pool registration failed",
            )

            print(
                f"Source: {source['name']}"
            )

            print(
                f"Destination: "
                f"{destination['name']}"
            )

            # 2. Ожидаем автоматического
            # создания трёх защищённых туннелей.

            initial = self.wait_for_secure_pool(
                source["name"],

                destination["node_id"],

                timeout=(
                    TUNNEL_POOL_READY_TIMEOUT_SECONDS
                ),
            )

            initial_tunnels = (
                initial["valid_tunnels"]
            )

            report["pool_before"] = initial["status"]

            report["tunnels_before"] = (
                initial_tunnels
            )

            save_report()

            initial_ids = {
                tunnel["tunnel_id"]

                for tunnel in initial_tunnels
            }

            print(
                f"Secure tunnels before failure: "
                f"{len(initial_tunnels)}"
            )

            # 3. Выбираем основной туннель.

            primary_id = initial["status"][
                "primary_tunnel_id"
            ]

            primary = next(
                (
                    tunnel

                    for tunnel in initial_tunnels

                    if tunnel["tunnel_id"]
                    == primary_id
                ),

                None,
            )

            require(
                primary is not None,

                "Primary secure tunnel unavailable",
            )

            report["original_tunnel"] = primary

            # 4. Передаём первое сообщение.

            before = self.send_verified_test_message(
                source,

                destination,

                primary,
            )

            report["message_before_failure"] = (
                before
            )

            save_report()

            require(
                before["passed"],

                "Message delivery before failure failed",
            )

            print(
                "Message before relay failure: True"
            )

            # 5. Повторно проверяем, что туннель
            # остаётся активным перед отказом.

            current = self.get_pool_info(
                source["name"],

                destination["node_id"],
            )

            current_primary = next(
                (
                    tunnel

                    for tunnel in current["tunnels"]

                    if tunnel["tunnel_id"]
                    == primary_id
                ),

                None,
            )

            require(
                current_primary is not None

                and current_primary["active"]
                is True

                and current_primary[
                    "e2e_established"
                ] is True

                and current_primary["route"]
                == primary["route"],

                "Original tunnel is no longer active",
            )

            # 6. Выбираем реального relay
            # из использованного маршрута.

            relay_ids = primary[
                "relay_node_ids"
            ]

            candidates = [
                node_id

                for node_id in relay_ids

                if node_id in nodes_by_id

                and node_id not in seed_ids

                and node_id
                != source["node_id"]

                and node_id
                != destination["node_id"]
            ]

            require(
                bool(candidates),

                "No eligible active relay",
            )

            victim_id = candidates[0]

            victim = nodes_by_id[victim_id]

            report["failed_relay"] = (
                victim["name"]
            )

            report["failed_relay_node_id"] = (
                victim_id
            )

            report["failed_tunnel_id"] = (
                primary_id
            )

            report["pool_immediately_before_fault"] = (
                current
            )

            report["original_route_names"] = [
                nodes_by_id[node_id]["name"]

                for node_id in primary["route"]
            ]

            pids_before = {
                name: process.pid

                for name, process
                in self.processes.items()
            }

            save_report()

            print(
                "Original route: "

                + " -> ".join(
                    report["original_route_names"]
                )
            )

            print(
                f"Active relay selected: "
                f"{victim['name']}"
            )

            # 7. Внезапно отключаем
            # активного ретранслятора.

            fault = self.crash_node(
                victim["name"],

                reason="active_tunnel_relay_failure",
            )

            report["fault"] = fault

            save_report()

            require(
                fault["stopped"] is True,

                "Relay process is still alive",
            )

            expected_alive = {
                name

                for name in pids_before

                if name != victim["name"]
            }

            require(
                set(self.get_alive_node_names())
                == expected_alive,

                "Unexpected process failure",
            )

            # 8. Ждём автоматического
            # восстановления защищённого пула.
            #
            # Никаких ручных build, refill,
            # close или repair не вызываем.

            recovered = self.wait_for_secure_pool(
                source["name"],

                destination["node_id"],

                timeout=(
                    TUNNEL_RECOVERY_TIMEOUT_SECONDS
                ),

                excluded_relay_id=victim_id,

                excluded_tunnel_id=primary_id,
            )

            recovered_tunnels = (
                recovered["valid_tunnels"]
            )

            recovered_ids = {
                tunnel["tunnel_id"]

                for tunnel in recovered_tunnels
            }

            new_tunnels = [
                tunnel

                for tunnel in recovered_tunnels

                if tunnel["tunnel_id"]
                not in initial_ids
            ]

            old_tunnel_removed = (
                primary_id not in recovered[
                    "status"
                ]["active_tunnel_ids"]
            )

            pool_restored = (
                recovered["ready"] is True

                and len(recovered_ids) >= 3

                and old_tunnel_removed

                and bool(new_tunnels)
            )

            report["pool_after"] = (
                recovered["status"]
            )

            report["tunnels_after"] = (
                recovered_tunnels
            )

            report["new_tunnels"] = (
                new_tunnels
            )

            report["old_tunnel_removed"] = (
                old_tunnel_removed
            )

            report["pool_restored"] = (
                pool_restored
            )

            report["pool_recovery_ms"] = (
                (
                    recovered[
                        "observed_monotonic_ns"
                    ]

                    - fault[
                        "finished_monotonic_ns"
                    ]

                ) / 1_000_000
            )

            save_report()

            require(
                pool_restored,

                "Secure pool was not restored",
            )

            print(
                f"Secure pool restored: "
                f"{pool_restored}"
            )

            print(
                f"New secure tunnels: "
                f"{len(new_tunnels)}"
            )

            # 9. Выбираем вновь созданный
            # защищённый туннель.

            replacement = new_tunnels[0]

            report["replacement_tunnel"] = (
                replacement
            )

            report["replacement_route_names"] = [
                nodes_by_id[node_id]["name"]

                for node_id
                in replacement["route"]
            ]

            require(
                victim_id
                not in replacement["route"]

                and replacement["tunnel_id"]
                != primary_id

                and replacement["relay_count"] >= 3

                and replacement["e2e_established"]
                is True,

                "Invalid replacement tunnel",
            )

            print(
                "New route: "

                + " -> ".join(
                    report[
                        "replacement_route_names"
                    ]
                )
            )

            # 10. Передаём новое сообщение.

            after = self.send_verified_test_message(
                source,

                destination,

                replacement,
            )

            report["message_after_failure"] = (
                after
            )

            save_report()

            # 11. Проверяем, что процессы
            # не перезапускались.

            actual_alive = set(
                self.get_alive_node_names()
            )

            same_processes = (
                actual_alive == expected_alive

                and all(
                    self.processes[name].pid
                    == pids_before[name]

                    for name in expected_alive
                )
            )

            report["same_surviving_processes"] = (
                same_processes
            )

            report["node_count_after"] = (
                len(actual_alive)
            )

            report["failed_relay_remains_stopped"] = (
                self.processes[
                    victim["name"]
                ].poll() is not None
            )

            report["message_before_passed"] = (
                before["passed"]
            )

            report["message_after_passed"] = (
                after["passed"]
            )

            report["fault_to_delivery_ms"] = (
                (
                    after[
                        "finished_monotonic_ns"
                    ]

                    - fault[
                        "finished_monotonic_ns"
                    ]

                ) / 1_000_000
            )

            report["passed"] = (
                before["passed"]

                and after["passed"]

                and pool_restored

                and same_processes

                and report[
                    "failed_relay_remains_stopped"
                ]
            )

            print(
                f"Message after relay failure: "
                f"{after['passed']}"
            )

            print(
                f"Pool recovery time: "
                f"{report['pool_recovery_ms']:.2f} ms"
            )

            print(
                f"Same surviving processes: "
                f"{same_processes}"
            )

        except Exception as exc:

            report["passed"] = False

            report["error_type"] = (
                type(exc).__name__
            )

            report["error"] = str(exc)

            print(
                f"Relay experiment error: {exc}"
            )

        finally:

            report["duration_ms"] = (
                time.monotonic_ns()
                - started_ns
            ) / 1_000_000

            save_report()

            self.record_event(
                "relay_failure_completed",

                passed=report["passed"],

                failed_relay=report.get(
                    "failed_relay"
                ),
            )

        print()
        print("=" * 60)
        print("RELAY FAILURE RESULT")
        print("=" * 60)

        print(
            f"Experiment passed: "
            f"{report['passed']}"
        )

        return report


    def stop_node(
        self,
        name: str,
    ) -> None:

        process = self.processes.get(
            name
        )

        if process is None:

            raise ValueError(
                f"Unknown node: {name}"
            )

        if process.poll() is not None:

            self.record_event(
                "node_already_stopped",

                node=name,

                pid=process.pid,

                returncode=process.returncode,
            )

            return

        method = "console_exit"

        self.record_event(
            "node_stop_begin",

            node=name,

            pid=process.pid,
        )

        try:

            if process.stdin is not None:

                process.stdin.write(
                    b"exit\n"
                )

                process.stdin.flush()

            process.wait(
                timeout=10.0
            )

        except (
            OSError,
            subprocess.TimeoutExpired,
        ):

            method = "terminate"

            if process.poll() is None:

                process.terminate()

            try:

                process.wait(
                    timeout=5.0
                )

            except subprocess.TimeoutExpired:

                method = "kill"

                process.kill()

                process.wait(
                    timeout=5.0
                )

        finally:

            if process.stdin is not None:

                process.stdin.close()

        self.record_event(
            "node_stopped",

            node=name,

            pid=process.pid,

            method=method,

            returncode=process.returncode,
        )

        print(
            f"[STOPPED] {name}: "
            f"method={method} "
            f"code={process.returncode}"
        )

    def stop_all(self) -> None:

        self.record_event(
            "network_stop_begin"
        )

        errors = []

        for name in reversed(
            list(self.processes)
        ):

            try:

                self.stop_node(name)

            except Exception as exc:

                errors.append(
                    {
                        "node": name,

                        "error": str(exc),
                    }
                )

        remaining = [
            name

            for name, process
            in self.processes.items()

            if process.poll() is None
        ]

        result = {
            "run_id": self.manifest["run_id"],

            "expected_nodes": (
                self.manifest["node_count"]
            ),

            "created_processes": (
                len(self.processes)
            ),

            "remaining_processes": remaining,

            "all_stopped": not remaining,

            "errors": errors,

            "processes": [
                {
                    "name": name,

                    "pid": process.pid,

                    "returncode": (
                        process.returncode
                    ),
                }

                for name, process
                in self.processes.items()
            ],
        }

        write_json(
            self.results_dir / "shutdown.json",
            result,
        )

        self.manifest["startup_status"] = (
            self.manifest["status"]
        )

        self.manifest["status"] = (
            "stopped"
            if not remaining and not errors
            else "shutdown_failed"
        )

        write_json(
            self.manifest_path,
            self.manifest,
        )

        self.record_event(
            "network_stop_complete",

            all_stopped=not remaining,

            remaining=remaining,

            errors=errors,
        )

        print()
        print("=" * 60)
        print("NETWORK SHUTDOWN")
        print("=" * 60)

        print(
            f"Remaining processes: "
            f"{len(remaining)}"
        )

        print(
            f"Shutdown errors: "
            f"{len(errors)}"
        )

        print(
            f"Results: {self.results_dir}"
        )

        if remaining or errors:

            raise RuntimeError(
                "Network shutdown failed"
            )




def main() -> int:

    parser = argparse.ArgumentParser(
        description=(
            "Advanced P2P network scaling experiment"
        )
    )

    parser.add_argument(
        "--base-config",

        type=Path,

        default=(
            ROOT / "configs" / "node1.json"
        ),
    )

    parser.add_argument(
        "--prepare-only",

        action="store_true",

        help=(
            "Generate identities and configs "
            "without starting nodes"
        ),
    )

    parser.add_argument(
        "--duration",

        type=float,

        default=30.0,

        help=(
            "Network observation time in seconds"
        ),
    )

    parser.add_argument(
        "--topology",
        choices=(
            "star",
            "ring",
            "tree",
            "multi-seed",
        ),
        default="star",
        help="Bootstrap topology",
    )

    parser.add_argument(
        "--check-diagnostics",
        action="store_true",
        help="Check node diagnostic commands",
    )

    parser.add_argument(
        "--convergence",
        action="store_true",
        help="Measure DHT operational convergence",
    )

    parser.add_argument(
        "--multihop",
        action="store_true",
        help="Run 30 confirmed multihop DHT lookups",
    )
    parser.add_argument(
        "--bootstrap-failure",
        action="store_true",
        help="Test DHT operation without bootstrap",
    )
    parser.add_argument(
        "--storage-failure",
        action="store_true",
        help="Test DHT replica holder failure",
    )
    parser.add_argument(
        "--lookup-failure",
        action="store_true",
        help="Test candidate failure during DHT lookup",
    )
    parser.add_argument(
        "--relay-failure",
        action="store_true",
        help="Test active tunnel relay failure",
    )

    args = parser.parse_args()

    if args.relay_failure:
        args.convergence = True

    if args.lookup_failure:
        args.convergence = True

    if sum((
            args.bootstrap_failure,
            args.storage_failure,
            args.lookup_failure,
            args.relay_failure,
    )) > 1:
        parser.error(
            "Run failure experiments separately"
        )

    if args.storage_failure:
        args.convergence = True

    if args.storage_failure and args.bootstrap_failure:
        parser.error(
            "Run storage and bootstrap failures separately"
        )



    if args.bootstrap_failure:
        args.convergence = True

    if args.multihop:
        args.convergence = True

    if args.duration < 0:

        parser.error(
            "--duration must not be negative"
        )

    manifest_path = prepare_network(
        base_config=args.base_config,
        topology=args.topology,
    )

    if args.prepare_only:

        return 0

    runner = NetworkRunner(
        manifest_path
    )

    convergence_pairs = None

    if args.convergence:
        convergence_pairs = (
            runner.build_convergence_pairs(
                CONVERGENCE_RANDOM_SEED
            )
        )

    try:
        cold_started_ns = time.monotonic_ns()
        runner.start_all()

        if args.convergence:

            convergence_result = (
                runner.wait_for_convergence(
                    cold_started_ns,
                    convergence_pairs,
                )
            )

            if not convergence_result["converged"]:
                return 1
            round_number = convergence_result[
                "rounds_completed"
            ]

            snapshot_path = (
                    runner.results_dir
                    / f"routing_round_{round_number:02d}.json"
            )

            routing_data = json.loads(
                snapshot_path.read_text(
                    encoding="utf-8"
                )
            )

            validation = runner.validate_routing_tables(
                routing_data["nodes"]
            )

            if not validation["valid"]:
                return 1
            if args.multihop:

                multihop_result = (
                    runner.run_multihop_lookups()
                )

                if not multihop_result["passed"]:
                    return 1

            if args.bootstrap_failure:
                bootstrap_result = (
                    runner.run_bootstrap_failure()
                )

                return (
                    0
                    if bootstrap_result["passed"]
                    else 1
                )
            if args.storage_failure:
                storage_result = (
                    runner.run_storage_failure()
                )

                return (
                    0
                    if storage_result["passed"]
                    else 1
                )
            if args.lookup_failure:
                lookup_failure_result = (
                    runner.run_lookup_failure()
                )

                return (
                    0
                    if lookup_failure_result["passed"]
                    else 1
                )
            if args.relay_failure:
                relay_failure_result = (
                    runner.run_relay_failure()
                )

                return (
                    0
                    if relay_failure_result["passed"]
                    else 1
                )

        deadline = (
            time.monotonic()
            + args.duration
        )

        while time.monotonic() < deadline:
            runner.check_all_alive()
            time.sleep(1.0)

        runner.check_all_alive()

        if args.check_diagnostics:
            runner.check_diagnostics()

        runner.record_event(
            "observation_completed",

            duration_seconds=args.duration,

            alive_nodes=len(
                runner.processes
            ),
        )

        print()
        print("All nodes are running.")

    except KeyboardInterrupt:

        print()
        print(
            "Stopping network by user request..."
        )

        runner.record_event(
            "user_interrupted"
        )

        return 130

    finally:

        runner.stop_all()

    return 0


if __name__ == "__main__":

    raise SystemExit(
        main()
    )

