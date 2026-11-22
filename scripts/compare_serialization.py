
"""
Сравнение JSON и MessagePack для актуального
PING-сообщения P2P-протокола.

Измеряются:
- размер сериализованного сообщения;
- скорость кодирования;
- скорость декодирования;
- сохранение исходных данных.
"""

from __future__ import annotations

import json
import statistics
import sys
import tempfile
import timeit

from pathlib import Path

import msgpack


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from p2p.identity.identity import (
    IDENTITY_ALGORITHM,
    load_or_create_identity,
)


ITERATIONS = 20_000
REPEATS = 7


def build_payloads(identity):
    """
    Создаёт одинаковое по смыслу сообщение PING
    для двух форматов сериализации.

    В JSON бинарные поля кодируются через hex.
    В MessagePack сохраняются как bytes.
    """

    sender_json = {
        "node_id": identity.node_id.hex(),
        "identity_algorithm": IDENTITY_ALGORITHM,
        "identity_public_key": identity.public_key.hex(),
        "host": "127.0.0.1",
        "port": 9101,
    }

    sender_msgpack = {
        "node_id": identity.node_id,
        "identity_algorithm": IDENTITY_ALGORITHM,
        "identity_public_key": identity.public_key,
        "host": "127.0.0.1",
        "port": 9101,
    }

    timestamp = 1_797_000_000_000

    json_payload = {
        "sender": sender_json,
        "timestamp_ms": timestamp,
    }

    msgpack_payload = {
        "sender": sender_msgpack,
        "timestamp_ms": timestamp,
    }

    return json_payload, msgpack_payload


def encode_json(payload):
    return json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def decode_json(data):
    return json.loads(data.decode("utf-8"))


def encode_msgpack(payload):
    return msgpack.packb(
        payload,
        use_bin_type=True,
    )


def decode_msgpack(data):
    return msgpack.unpackb(
        data,
        raw=False,
    )


def median_ns_per_operation(
    statement,
    variables,
):
    samples = timeit.repeat(
        statement,
        globals=variables,
        number=ITERATIONS,
        repeat=REPEATS,
    )

    return (
        statistics.median(samples)
        * 1_000_000_000
        / ITERATIONS
    )


def main():
    # Создаём настоящую идентичность Ed25519.
    # Временный каталог удалится после эксперимента.
    with tempfile.TemporaryDirectory() as directory:
        identity = load_or_create_identity(
            Path(directory) / "identity"
        )

        json_payload, msgpack_payload = build_payloads(
            identity
        )

        json_bytes = encode_json(json_payload)
        msgpack_bytes = encode_msgpack(msgpack_payload)

        # Проверка корректности сериализации.
        assert decode_json(json_bytes) == json_payload
        assert decode_msgpack(
            msgpack_bytes
        ) == msgpack_payload

        # Проверка представления бинарных полей.
        assert len(identity.node_id) == 32
        assert len(identity.public_key) == 32

        assert (
            bytes.fromhex(
                decode_json(json_bytes)["sender"]["node_id"]
            )
            == identity.node_id
        )

        assert (
            decode_msgpack(msgpack_bytes)["sender"]["node_id"]
            == identity.node_id
        )

        variables = {
            "encode_json": encode_json,
            "decode_json": decode_json,
            "encode_msgpack": encode_msgpack,
            "decode_msgpack": decode_msgpack,
            "json_payload": json_payload,
            "msgpack_payload": msgpack_payload,
            "json_bytes": json_bytes,
            "msgpack_bytes": msgpack_bytes,
        }

        json_encode = median_ns_per_operation(
            "encode_json(json_payload)",
            variables,
        )

        json_decode = median_ns_per_operation(
            "decode_json(json_bytes)",
            variables,
        )

        msgpack_encode = median_ns_per_operation(
            "encode_msgpack(msgpack_payload)",
            variables,
        )

        msgpack_decode = median_ns_per_operation(
            "decode_msgpack(msgpack_bytes)",
            variables,
        )

        print("=== P2P SERIALIZATION COMPARISON ===")
        print(f"Identity: {IDENTITY_ALGORITHM}")
        print(f"NodeID length: {len(identity.node_id)} bytes")
        print(
            f"Public key length: "
            f"{len(identity.public_key)} bytes"
        )
        print(
            f"Iterations: {ITERATIONS}; "
            f"repeats: {REPEATS}"
        )
        print()

        print(
            f"{'Format':<12}"
            f"{'Size, B':>12}"
            f"{'Encode, ns':>16}"
            f"{'Decode, ns':>16}"
        )

        print("-" * 56)

        print(
            f"{'JSON':<12}"
            f"{len(json_bytes):>12}"
            f"{json_encode:>16.1f}"
            f"{json_decode:>16.1f}"
        )

        print(
            f"{'MessagePack':<12}"
            f"{len(msgpack_bytes):>12}"
            f"{msgpack_encode:>16.1f}"
            f"{msgpack_decode:>16.1f}"
        )

        print()

        reduction = (
            (len(json_bytes) - len(msgpack_bytes))
            / len(json_bytes)
            * 100
        )

        print(
            f"MessagePack size reduction: "
            f"{reduction:.2f}%"
        )

        print("Round-trip validation: PASSED")
        print("Binary fields validation: PASSED")


if __name__ == "__main__":
    main()
