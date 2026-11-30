import pytest

from concurrent.futures import ThreadPoolExecutor

from p2p.tunnel.app_messages import create_app_message

from p2p.tunnel.app_storage import (
    ApplicationMessageStorage,
    AppStorageError,
    AppMessageConflictError,
    MessageDirection,
    MessageStatus,
)


LOCAL = b"\x01" * 32
PEER = b"\x02" * 32
OTHER = b"\x03" * 32

MESSAGE_ID = b"\xaa" * 16


@pytest.fixture
def storage(tmp_path):

    return ApplicationMessageStorage(
        tmp_path / "messages.sqlite3",
        LOCAL,
    )


def outgoing(**changes):

    message = create_app_message(
        sender_node_id=LOCAL,
        recipient_node_id=PEER,
        content=b"hello",
        message_id=MESSAGE_ID,
        timestamp_ms=1000,
    )

    message.update(changes)

    return message


def incoming(**changes):

    message = create_app_message(
        sender_node_id=PEER,
        recipient_node_id=LOCAL,
        content=b"hello",
        message_id=MESSAGE_ID,
        timestamp_ms=1000,
    )

    message.update(changes)

    return message


def test_database_created(storage):

    assert storage.path.exists()

    assert storage.history() == ()


def test_save_outgoing(storage):

    message = outgoing()

    record, created = storage.save_outgoing(
        message
    )

    assert created is True

    assert record.status == MessageStatus.PENDING

    assert (
        record.direction
        == MessageDirection.OUTGOING
    )

    assert record.to_payload() == message


def test_save_incoming(storage):

    message = incoming()

    record, created = storage.save_incoming(
        message
    )

    assert created is True

    assert record.status == MessageStatus.RECEIVED

    assert (
        record.direction
        == MessageDirection.INCOMING
    )

    assert record.to_payload() == message


def test_get_message(storage):

    expected, _ = storage.save_outgoing(
        outgoing()
    )

    actual = storage.get(
        LOCAL,
        MESSAGE_ID,
    )

    assert actual == expected


def test_unknown_message(storage):

    assert storage.get(
        LOCAL,
        MESSAGE_ID,
    ) is None


def test_duplicate_incoming(storage):

    first, created = storage.save_incoming(
        incoming()
    )

    assert created

    second, created = storage.save_incoming(
        incoming()
    )

    assert not created

    assert first == second

    assert len(storage.history()) == 1


def test_duplicate_outgoing(storage):

    first, _ = storage.save_outgoing(
        outgoing()
    )

    second, created = storage.save_outgoing(
        outgoing(timestamp_ms=2000)
    )

    assert not created

    assert first == second

    assert second.timestamp_ms == 1000


@pytest.mark.parametrize(
    "changes",
    [
        {"content": b"modified"},
        {"timestamp_ms": 2000},
    ],
)
def test_incoming_conflict(
    storage,
    changes,
):

    storage.save_incoming(
        incoming()
    )

    with pytest.raises(AppMessageConflictError):

        storage.save_incoming(
            incoming(**changes)
        )

    assert len(storage.history()) == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"content": b"modified"},
        {"recipient_node_id": OTHER},
    ],
)
def test_outgoing_conflict(
    storage,
    changes,
):

    storage.save_outgoing(
        outgoing()
    )

    with pytest.raises(AppMessageConflictError):

        storage.save_outgoing(
            outgoing(**changes)
        )


def test_same_id_different_senders(storage):

    storage.save_incoming(
        incoming()
    )

    storage.save_incoming(
        incoming(sender_node_id=OTHER)
    )

    assert len(storage.history()) == 2


def test_same_id_both_directions(storage):

    storage.save_outgoing(
        outgoing()
    )

    storage.save_incoming(
        incoming()
    )

    assert len(storage.history()) == 2


def test_mark_delivered(storage):

    storage.save_outgoing(
        outgoing()
    )

    record = storage.set_outgoing_status(
        MESSAGE_ID,
        MessageStatus.DELIVERED,
    )

    assert record.status == MessageStatus.DELIVERED

    assert (
        storage.get(LOCAL, MESSAGE_ID).status
        == MessageStatus.DELIVERED
    )


def test_mark_unconfirmed(storage):

    storage.save_outgoing(
        outgoing()
    )

    record = storage.set_outgoing_status(
        MESSAGE_ID,
        MessageStatus.UNCONFIRMED,
    )

    assert (
        record.status
        == MessageStatus.UNCONFIRMED
    )


def test_retry_status(storage):

    storage.save_outgoing(
        outgoing()
    )

    storage.set_outgoing_status(
        MESSAGE_ID,
        MessageStatus.UNCONFIRMED,
    )

    record = storage.set_outgoing_status(
        MESSAGE_ID,
        MessageStatus.PENDING,
    )

    assert record.status == MessageStatus.PENDING


@pytest.mark.parametrize(
    "status",
    [
        MessageStatus.PENDING,
        MessageStatus.UNCONFIRMED,
    ],
)
def test_delivered_status_is_final(
    storage,
    status,
):

    storage.save_outgoing(
        outgoing()
    )

    storage.set_outgoing_status(
        MESSAGE_ID,
        MessageStatus.DELIVERED,
    )

    record = storage.set_outgoing_status(
        MESSAGE_ID,
        status,
    )

    assert record.status == MessageStatus.DELIVERED


def test_unknown_status_update(storage):

    with pytest.raises(AppStorageError):

        storage.set_outgoing_status(
            MESSAGE_ID,
            MessageStatus.DELIVERED,
        )


def test_invalid_status(storage):

    storage.save_outgoing(
        outgoing()
    )

    with pytest.raises(AppStorageError):

        storage.set_outgoing_status(
            MESSAGE_ID,
            MessageStatus.RECEIVED,
        )


def test_wrong_outgoing_sender(storage):

    with pytest.raises(AppStorageError):

        storage.save_outgoing(
            outgoing(sender_node_id=OTHER)
        )


def test_wrong_incoming_recipient(storage):

    with pytest.raises(AppStorageError):

        storage.save_incoming(
            incoming(recipient_node_id=OTHER)
        )


def test_history_order(storage):

    storage.save_outgoing(
        outgoing(timestamp_ms=1000)
    )

    storage.save_incoming(
        incoming(timestamp_ms=2000)
    )

    records = storage.history()

    assert [
        record.timestamp_ms
        for record in records
    ] == [2000, 1000]


def test_history_peer_filter(storage):

    storage.save_incoming(
        incoming()
    )

    storage.save_incoming(
        incoming(sender_node_id=OTHER)
    )

    records = storage.history(
        peer_node_id=PEER
    )

    assert len(records) == 1

    assert records[0].sender_node_id == PEER


def test_history_direction_filter(storage):

    storage.save_outgoing(
        outgoing()
    )

    storage.save_incoming(
        incoming()
    )

    records = storage.history(
        direction=MessageDirection.INCOMING
    )

    assert len(records) == 1

    assert (
        records[0].direction
        == MessageDirection.INCOMING
    )


def test_history_limit(storage):

    storage.save_outgoing(
        outgoing()
    )

    storage.save_incoming(
        incoming()
    )

    assert len(
        storage.history(limit=1)
    ) == 1


@pytest.mark.parametrize(
    "limit",
    [0, -1, True, 10001],
)
def test_invalid_history_limit(
    storage,
    limit,
):

    with pytest.raises(AppStorageError):

        storage.history(limit=limit)


def test_persistence_after_reopen(storage):

    storage.save_outgoing(
        outgoing()
    )

    storage.save_incoming(
        incoming()
    )

    storage.set_outgoing_status(
        MESSAGE_ID,
        MessageStatus.DELIVERED,
    )

    reopened = ApplicationMessageStorage(
        storage.path,
        LOCAL,
    )

    assert len(reopened.history()) == 2

    assert (
        reopened.get(LOCAL, MESSAGE_ID).status
        == MessageStatus.DELIVERED
    )


def test_deduplication_after_reopen(storage):

    storage.save_incoming(
        incoming()
    )

    reopened = ApplicationMessageStorage(
        storage.path,
        LOCAL,
    )

    _, created = reopened.save_incoming(
        incoming()
    )

    assert not created

    assert len(reopened.history()) == 1


def test_database_identity_mismatch(storage):

    with pytest.raises(AppStorageError):

        ApplicationMessageStorage(
            storage.path,
            OTHER,
        )


def test_unicode_content(storage):

    content = "Привет, защищённая сеть!".encode(
        "utf-8"
    )

    record, _ = storage.save_incoming(
        incoming(content=content)
    )

    assert record.content == content


def test_binary_content(storage):

    content = bytes(range(256))

    record, _ = storage.save_incoming(
        incoming(content=content)
    )

    assert record.content == content


def test_uint64_timestamp(storage):

    timestamp = 2**64 - 1

    record, _ = storage.save_incoming(
        incoming(timestamp_ms=timestamp)
    )

    assert record.timestamp_ms == timestamp


def test_concurrent_duplicate_insertion(storage):

    message = incoming()

    def save(_):

        _, created = storage.save_incoming(
            message
        )

        return created

    with ThreadPoolExecutor(
        max_workers=5
    ) as executor:

        results = list(
            executor.map(save, range(10))
        )

    assert results.count(True) == 1

    assert results.count(False) == 9

    assert len(storage.history()) == 1

def test_recover_pending_messages(storage):

    storage.save_outgoing(
        outgoing()
    )

    assert storage.recover_pending() == 1

    record = storage.get(
        LOCAL,
        MESSAGE_ID,
    )

    assert record.status == MessageStatus.UNCONFIRMED

    assert record.content == b"hello"

    assert record.timestamp_ms == 1000


def test_recover_preserves_delivered(storage):

    storage.save_outgoing(
        outgoing()
    )

    storage.set_outgoing_status(
        MESSAGE_ID,
        MessageStatus.DELIVERED,
    )

    assert storage.recover_pending() == 0

    assert (
        storage.get(LOCAL, MESSAGE_ID).status
        == MessageStatus.DELIVERED
    )


def test_recover_preserves_incoming(storage):

    original, _ = storage.save_incoming(
        incoming()
    )

    assert storage.recover_pending() == 0

    assert storage.get(
        PEER,
        MESSAGE_ID,
    ) == original


def test_recover_is_idempotent(storage):

    storage.save_outgoing(
        outgoing()
    )

    assert storage.recover_pending() == 1

    assert storage.recover_pending() == 0


def test_recover_after_database_reopen(storage):

    original, _ = storage.save_outgoing(
        outgoing()
    )

    reopened = ApplicationMessageStorage(
        storage.path,
        LOCAL,
    )

    assert reopened.recover_pending() == 1

    recovered = reopened.get(
        LOCAL,
        MESSAGE_ID,
    )

    assert recovered.status == MessageStatus.UNCONFIRMED

    assert (
        recovered.to_payload()
        == original.to_payload()
    )