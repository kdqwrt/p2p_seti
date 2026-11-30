import json
from dataclasses import asdict, replace

import pytest

from p2p.config import ConfigError, NodeConfig


@pytest.fixture
def config():
    return NodeConfig(
        node_state_dir="state/test",
        listen_host="127.0.0.1",
        listen_port=9101,
        bootstrap_peers=[],

        node_id_bits=256,
        k_bucket_size=4,
        alpha=3,

        connect_timeout_ms=2000,
        read_timeout_ms=2000,
        ping_timeout_ms=2000,

        max_frame_payload=65536,
        protocol_version=1,

        log_level="INFO",
        log_file="logs/test.log",

        transport_mode="tcp",
    )


TUNNEL_FIELDS = (
    "tunnel_relay_count",
    "tunnel_max_hops",
    "tunnel_ttl_seconds",
    "tunnel_pool_size",
    "tunnel_build_timeout_ms",
    "tunnel_ack_timeout_ms",
    "tunnel_health_check_interval_ms",
    "tunnel_failure_threshold",
    "tunnel_rebuild_attempts",
)


def test_default_tunnel_config(config):
    config.validate()

    assert config.tunnel_relay_count == 3
    assert config.tunnel_max_hops == 8
    assert config.tunnel_ttl_seconds == 300
    assert config.tunnel_pool_size == 3

    assert config.tunnel_build_timeout_ms == 15000
    assert config.tunnel_ack_timeout_ms == 5000
    assert config.tunnel_health_check_interval_ms == 5000

    assert config.tunnel_failure_threshold == 2
    assert config.tunnel_rebuild_attempts == 3


def test_custom_tunnel_config(config):
    config = replace(
        config,
        tunnel_relay_count=4,
        tunnel_max_hops=6,
        tunnel_pool_size=5,
        tunnel_ttl_seconds=600,
    )

    config.validate()

    assert config.tunnel_relay_count == 4
    assert config.tunnel_max_hops == 6
    assert config.tunnel_pool_size == 5
    assert config.tunnel_ttl_seconds == 600


@pytest.mark.parametrize(
    "field_name",
    TUNNEL_FIELDS,
)
@pytest.mark.parametrize(
    "value",
    [0, -1, True, 1.5, "3", None],
)
def test_invalid_tunnel_settings(
    config,
    field_name,
    value,
):
    config = replace(
        config,
        **{field_name: value},
    )

    with pytest.raises(
        ConfigError,
        match=field_name,
    ):
        config.validate()


def test_reject_two_relays(config):
    config = replace(
        config,
        tunnel_relay_count=2,
    )

    with pytest.raises(
        ConfigError,
        match="tunnel_relay_count",
    ):
        config.validate()


def test_reject_insufficient_max_hops(config):
    config = replace(
        config,
        tunnel_relay_count=5,
        tunnel_max_hops=5,
    )

    with pytest.raises(
        ConfigError,
        match="tunnel_max_hops",
    ):
        config.validate()


def test_accept_minimum_max_hops(config):
    config = replace(
        config,
        tunnel_relay_count=3,
        tunnel_max_hops=4,
    )

    config.validate()


def test_reject_small_pool(config):
    config = replace(
        config,
        tunnel_pool_size=2,
    )

    with pytest.raises(
        ConfigError,
        match="tunnel_pool_size",
    ):
        config.validate()


@pytest.mark.parametrize(
    "field_name",
    [
        "tunnel_build_timeout_ms",
        "tunnel_ack_timeout_ms",
        "tunnel_health_check_interval_ms",
    ],
)
def test_reject_timeout_equal_to_ttl(
    config,
    field_name,
):
    config = replace(
        config,
        **{
            field_name:
                config.tunnel_ttl_seconds * 1000
        },
    )

    with pytest.raises(
        ConfigError,
        match=field_name,
    ):
        config.validate()


def test_reject_excessive_failure_detection(config):
    config = replace(
        config,
        tunnel_health_check_interval_ms=100000,
        tunnel_failure_threshold=3,
    )

    with pytest.raises(
        ConfigError,
        match="failure detection",
    ):
        config.validate()


def test_timeout_conversion(config):
    assert config.tunnel_build_timeout == 15.0
    assert config.tunnel_ack_timeout == 5.0
    assert config.tunnel_health_check_interval == 5.0


def test_load_old_config(config, tmp_path):
    data = asdict(config)

    for name in TUNNEL_FIELDS:
        data.pop(name)

    path = tmp_path / "old_config.json"

    path.write_text(
        json.dumps(data),
        encoding="utf-8",
    )

    loaded = NodeConfig.from_file(path)

    assert loaded.tunnel_relay_count == 3
    assert loaded.tunnel_max_hops == 8
    assert loaded.tunnel_pool_size == 3
    assert loaded.tunnel_ttl_seconds == 300


def test_load_custom_tunnel_config(
    config,
    tmp_path,
):
    data = asdict(config)

    data.update({
        "tunnel_relay_count": 4,
        "tunnel_max_hops": 6,
        "tunnel_pool_size": 4,
        "tunnel_ttl_seconds": 600,
        "tunnel_build_timeout_ms": 20000,
        "tunnel_ack_timeout_ms": 7000,
        "tunnel_health_check_interval_ms": 8000,
        "tunnel_failure_threshold": 3,
        "tunnel_rebuild_attempts": 5,
    })

    path = tmp_path / "custom_config.json"

    path.write_text(
        json.dumps(data),
        encoding="utf-8",
    )

    loaded = NodeConfig.from_file(path)

    for name in TUNNEL_FIELDS:
        assert getattr(loaded, name) == data[name]


def test_reject_invalid_json_tunnel_config(
    config,
    tmp_path,
):
    data = asdict(config)
    data["tunnel_pool_size"] = 1

    path = tmp_path / "invalid_config.json"

    path.write_text(
        json.dumps(data),
        encoding="utf-8",
    )

    with pytest.raises(
        ConfigError,
        match="tunnel_pool_size",
    ):
        NodeConfig.from_file(path)


def test_tunnel_settings_with_ake(config):
    config = replace(
        config,
        transport_mode="ake",
        ake_max_packet=65536,
        ake_max_message=60000,
        ake_handshake_timeout_ms=5000,
    )

    config.validate()

    assert config.tunnel_pool_size == 3
    assert config.get_ake_options() is not None


def test_invalid_tunnel_settings_with_ake(config):
    config = replace(
        config,
        transport_mode="ake",
        ake_max_packet=65536,
        ake_max_message=60000,
        ake_handshake_timeout_ms=5000,
        tunnel_pool_size=1,
    )

    with pytest.raises(
        ConfigError,
        match="tunnel_pool_size",
    ):
        config.validate()
