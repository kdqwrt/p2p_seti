
import json

import msgpack


def encode(payload, fmt):
    if fmt == "json":
        return json.dumps(payload).encode("utf-8")

    if fmt == "msgpack":
        return msgpack.packb(
            payload,
            use_bin_type=True,
        )

    raise ValueError(fmt)


def decode(data, fmt):
    if fmt == "json":
        return json.loads(data.decode("utf-8"))

    if fmt == "msgpack":
        return msgpack.unpackb(
            data,
            raw=False,
            strict_map_key=True,
        )

    raise ValueError(fmt)


def validate_ping(payload, allow_extension=False):
    if not isinstance(payload, dict):
        raise ValueError("Root must be a dictionary")

    required = {"sender", "timestamp_ms"}
    allowed = set(required)

    if allow_extension:
        allowed.add("capabilities")

    if not required.issubset(payload):
        raise ValueError("Missing required fields")

    if set(payload) - allowed:
        raise ValueError("Unknown fields")

    if not isinstance(payload["sender"], str):
        raise ValueError("Invalid sender")

    if type(payload["timestamp_ms"]) is not int:
        raise ValueError("Invalid timestamp")

    if not 0 <= payload["timestamp_ms"] < 2**64:
        raise ValueError("Timestamp out of range")

    if "capabilities" in payload:
        value = payload["capabilities"]

        if not isinstance(value, list) or not all(
            isinstance(item, str) for item in value
        ):
            raise ValueError("Invalid capabilities")

    return True


BASE = {
    "sender": "node-a",
    "timestamp_ms": 1000,
}

CASES = {
    "valid": BASE,
    "missing_field": {
        "sender": "node-a",
    },
    "wrong_type": {
        "sender": "node-a",
        "timestamp_ms": "1000",
    },
    "unknown_field": {
        **BASE,
        "unexpected": True,
    },
    "extended": {
        **BASE,
        "capabilities": ["find-node"],
    },
}


def main():
    for fmt in ("json", "msgpack"):
        print(f"\n=== {fmt.upper()} ===")

        for name, payload in CASES.items():
            data = encode(payload, fmt)
            decoded = decode(data, fmt)

            try:
                validate_ping(decoded)
                strict_result = "ACCEPT"
            except ValueError:
                strict_result = "REJECT"

            try:
                validate_ping(
                    decoded,
                    allow_extension=True,
                )
                extended_result = "ACCEPT"
            except ValueError:
                extended_result = "REJECT"

            print(
                f"{name:<16} "
                f"strict={strict_result:<6} "
                f"extended={extended_result:<6}"
            )

        # Проверяем обработку повреждённого
        # сериализованного сообщения.
        malformed = (
            b'{"sender":'
            if fmt == "json"
            else b"\xc1"
        )

        try:
            decode(malformed, fmt)
            print("malformed: ACCEPT")
        except (
            ValueError,
            UnicodeError,
            msgpack.exceptions.UnpackException,
        ):
            print("malformed: REJECT")


if __name__ == "__main__":
    main()
