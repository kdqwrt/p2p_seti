
from dataclasses import replace

import pytest

from p2p.config import ConfigError, NodeConfig

from p2p.file_transfer.constants import (
    DEFAULT_FILE_CHUNK_SIZE,
    DEFAULT_MAX_FILE_SIZE,
    MAX_FILE_CHUNK_SIZE,
    MIN_FILE_CHUNK_SIZE,
)


@pytest.fixture
def config(tmp_path):
    return NodeConfig(
        node_state_dir=str(tmp_path / "state"),
        listen_host="127.0.0.1",
        listen_port=9101,
        bootstrap_peers=[],
        node_id_bits=256,
        k_bucket_size=4,
        alpha=3,
        connect_timeout_ms=3000,
        read_timeout_ms=5000,
        ping_timeout_ms=5000,
        max_frame_payload=65536,
        protocol_version=1,
        log_level="INFO",
        log_file=str(tmp_path / "node.log"),
        transport_mode="ake",
        ake_max_packet=65536,
        ake_max_message=60000,
        ake_handshake_timeout_ms=5000,
    )


def test_file_transfer_disabled_by_default(config):
    assert config.file_transfer_enabled is False


def test_default_chunk_size(config):
    assert config.file_chunk_size == DEFAULT_FILE_CHUNK_SIZE


def test_default_max_file_size(config):
    assert config.file_max_size == DEFAULT_MAX_FILE_SIZE


def test_default_file_settings_valid(config):
    config.validate_file_settings()


def test_enabled_file_transfer_valid(config):
    config.file_transfer_enabled = True
    config.validate_file_settings()


@pytest.mark.parametrize(
    "value",
    [None, 0, 1, "true", "false", []],
)
def test_invalid_enabled_flag(config, value):
    config.file_transfer_enabled = value

    with pytest.raises(ConfigError):
        config.validate_file_settings()


@pytest.mark.parametrize(
    "field",
    [
        "file_chunk_size",
        "file_max_size",
        "file_timeout_seconds",
        "file_ack_timeout_ms",
        "file_max_retries",
        "file_max_active_transfers",
    ],
)
@pytest.mark.parametrize(
    "value",
    [0, -1, True, False, None, "1024", 1.5],
)
def test_invalid_numeric_settings(config, field, value):
    invalid_config = replace(
        config,
        **{field: value},
    )

    with pytest.raises(ConfigError):
        invalid_config.validate_file_settings()


@pytest.mark.parametrize(
    "chunk_size",
    [
        MIN_FILE_CHUNK_SIZE,
        4096,
        16384,
        32768,
        MAX_FILE_CHUNK_SIZE,
    ],
)
def test_valid_chunk_sizes(config, chunk_size):
    config.file_transfer_enabled = True
    config.file_chunk_size = chunk_size

    config.validate_file_settings()


@pytest.mark.parametrize(
    "chunk_size",
    [
        MIN_FILE_CHUNK_SIZE - 1,
        MAX_FILE_CHUNK_SIZE + 1,
        65536,
        1000000,
    ],
)
def test_invalid_chunk_sizes(config, chunk_size):
    config.file_chunk_size = chunk_size

    with pytest.raises(ConfigError):
        config.validate_file_settings()


@pytest.mark.parametrize("transport", ["tcp", "tls"])
def test_file_transfer_requires_ake(config, transport):
    config.file_transfer_enabled = True
    config.transport_mode = transport

    with pytest.raises(ConfigError):
        config.validate_file_settings()


def test_disabled_file_transfer_allows_tcp(config):
    config.file_transfer_enabled = False
    config.transport_mode = "tcp"

    config.validate_file_settings()


def test_frame_limit_validation(config):
    config.file_transfer_enabled = True
    config.max_frame_payload = 4096

    with pytest.raises(ConfigError):
        config.validate_file_settings()


def test_file_size_protocol_limit(config):
    config.file_max_size = 2 ** 63

    with pytest.raises(ConfigError):
        config.validate_file_settings()


def test_max_retry_limit(config):
    config.file_max_retries = 101

    with pytest.raises(ConfigError):
        config.validate_file_settings()


def test_max_active_transfer_limit(config):
    config.file_max_active_transfers = 1025

    with pytest.raises(ConfigError):
        config.validate_file_settings()


@pytest.mark.parametrize("ack_timeout", [300000, 300001])
def test_ack_timeout_limit(config, ack_timeout):
    config.file_timeout_seconds = 300
    config.file_ack_timeout_ms = ack_timeout

    with pytest.raises(ConfigError):
        config.validate_file_settings()