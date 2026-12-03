
from __future__ import annotations

import asyncio
import ssl
from collections import Counter
from dataclasses import asdict, dataclass
from typing import Awaitable, Callable, TypeVar

from p2p.identity.tls_peer import TLSPeerError
from p2p.protocol.codec import ProtocolError
from p2p.transport.connection import RpcError


T = TypeVar("T")


@dataclass(frozen=True)
class RPCDiagnosticStats:
    operation: str
    total: int
    successful: int
    failed: int
    cancelled: int
    error_categories: dict[str, int]

    def to_dict(self) -> dict:
        return asdict(self)



def classify_rpc_error(exc: BaseException) -> str:

    if isinstance(exc, asyncio.CancelledError):
        return "cancelled"

    chain = []
    visited = set()
    current = exc

    while current is not None and id(current) not in visited:
        visited.add(id(current))
        chain.append(current)

        current = (
            current.__cause__
            if current.__cause__ is not None
            else (
                None
                if current.__suppress_context__
                else current.__context__
            )
        )


    if any(
        isinstance(error, (ssl.SSLError, TLSPeerError))
        for error in chain
    ):
        return "tls_error"


    if any(
        isinstance(error, TimeoutError)
        for error in chain
    ):
        return "timeout"

    if any(
        isinstance(error, ProtocolError)
        for error in chain
    ):
        return "protocol_error"

    if any(
        isinstance(error, ConnectionError)
        for error in chain
    ):
        return "connection_error"

    if any(
        isinstance(error, OSError)
        for error in chain
    ):
        return "network_error"

    if any(
        isinstance(error, RpcError)
        for error in chain
    ):
        return "rpc_error"

    return "unexpected_error"



class RPCDiagnostics:
    def __init__(self) -> None:
        self._successful: Counter[str] = Counter()
        self._errors: dict[str, Counter[str]] = {}

    async def measure(
        self,
        operation: str,
        callback: Callable[[], Awaitable[T]],
    ) -> T:
        if not operation:
            raise ValueError("Operation name cannot be empty")

        try:
            result = await callback()

        except BaseException as exc:
            category = classify_rpc_error(exc)

            if operation not in self._errors:
                self._errors[operation] = Counter()

            self._errors[operation][category] += 1

            # Не скрываем ошибку от вызывающего кода.
            raise

        else:
            self._successful[operation] += 1
            return result

    def stats(self, operation: str) -> RPCDiagnosticStats:
        errors = self._errors.get(operation, Counter())

        cancelled = errors["cancelled"]
        failed = sum(errors.values()) - cancelled
        successful = self._successful[operation]

        return RPCDiagnosticStats(
            operation=operation,
            total=successful + failed + cancelled,
            successful=successful,
            failed=failed,
            cancelled=cancelled,
            error_categories=dict(errors),
        )
