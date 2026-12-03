from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path

from p2p.monitoring.rpc_diagnostics import RPCDiagnosticStats


class DiagnosticEventLogger:

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )
        self._lock = threading.Lock()

    @staticmethod
    def _timestamp() -> str:
        return datetime.now(timezone.utc).isoformat()

    def _write(self, event_type: str, data: dict) -> None:
        event = {
            "schema_version": 1,
            "timestamp_utc": self._timestamp(),
            "event_type": event_type,
            "data": data,
        }

        line = json.dumps(
            event,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )

        with self._lock:
            with self.path.open(
                "a",
                encoding="utf-8",
            ) as file:
                file.write(line + "\n")

    def log_event(
        self,
        event_type: str,
        data: dict,
    ) -> None:
        """Записывает только разрешённые диагностические поля."""

        if not isinstance(event_type, str) or not event_type:
            raise ValueError("event_type must be non-empty")

        if not isinstance(data, dict):
            raise TypeError("data must be a dictionary")

        # Явный список допустимых полей.
        # Его будем расширять вместе с RPC, AKE и туннелями.
        allowed_fields = {
            "node_id",
            "peer_node_id",
            "operation",
            "status",
            "duration_ms",
            "rpc_count",
            "iterations",
            "timeouts",
            "tunnel_id",
            "message_id",
            "error_category",
            "contacts_count",
        }

        unknown = set(data) - allowed_fields

        if unknown:
            raise ValueError(
                f"Unsupported diagnostic fields: {sorted(unknown)}"
            )

        self._write(event_type, data)

    def log_rpc_diagnostics(
        self,
        stats: RPCDiagnosticStats,
    ) -> None:
        """Записывает агрегированную статистику RPC."""

        self._write(
            "rpc_diagnostics",
            {
                "operation": stats.operation,
                "total": stats.total,
                "successful": stats.successful,
                "failed": stats.failed,
                "cancelled": stats.cancelled,
                "error_categories": dict(
                    stats.error_categories
                ),
            },
        )
