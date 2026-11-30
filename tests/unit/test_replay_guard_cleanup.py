
from pathlib import Path

from p2p.transport.replay_guard import ReplayGuard


def test_replay_database_can_be_deleted(tmp_path):
    path = tmp_path / "replay.sqlite3"
    guard = ReplayGuard(path)

    first = guard.register(
        peer_node_id=b"\x01" * 32,
        message_id=b"\x02" * 16,
        session_id=b"\x03" * 16,
        message_type=1,
        payload=b"PING",
    )

    assert first is True
    assert path.exists()

    # Особенно важно для Windows:
    # файл должен освобождаться без сборки мусора.
    path.unlink()

    assert not path.exists()


def test_replay_protection_after_reopening(tmp_path):
    path = tmp_path / "replay.sqlite3"

    parameters = {
        "peer_node_id": b"\x01" * 32,
        "message_id": b"\x02" * 16,
        "session_id": b"\x03" * 16,
        "message_type": 1,
        "payload": b"PING",
    }

    first_guard = ReplayGuard(path)

    assert first_guard.register(**parameters) is True

    # Повторно открываем ту же базу.
    second_guard = ReplayGuard(path)

    assert second_guard.register(**parameters) is False


def test_replay_database_can_be_renamed(tmp_path):
    path = tmp_path / "replay.sqlite3"
    guard = ReplayGuard(path)

    guard.register(
        peer_node_id=b"\x01" * 32,
        message_id=b"\x02" * 16,
        session_id=b"\x03" * 16,
        message_type=1,
        payload=b"PING",
    )

    renamed = tmp_path / "replay_moved.sqlite3"

    path.rename(renamed)

    assert renamed.exists()
    assert not path.exists()
