import pytest

from p2p.tunnel.app_messages import (
    create_app_message,
)

from p2p.tunnel.app_storage import (
    ApplicationMessageStorage,
    AppStorageError,
    MessageDirection,
    MessageStatus,
)


LOCAL = b"\x01" * 32

PEER = b"\x02" * 32

OTHER = b"\x03" * 32


@pytest.fixture
def storage(tmp_path):

    return ApplicationMessageStorage(
        tmp_path / "messages.sqlite3",
        LOCAL,
    )


def save_message(
    storage,
    *,
    number=1,
    recipient=PEER,
    timestamp=1000,
    status=MessageStatus.UNCONFIRMED,
):

    message = create_app_message(
        sender_node_id=LOCAL,
        recipient_node_id=recipient,
        content=b"Test message",
        message_id=number.to_bytes(16, "big"),
        timestamp_ms=timestamp,
    )

    storage.save_outgoing(message)

    return storage.set_outgoing_status(
        message["message_id"],
        status,
    )


def test_empty_storage(storage):

    assert storage.get_unconfirmed(
        PEER
    ) == ()


def test_unconfirmed_message_selected(storage):

    record = save_message(storage)

    assert storage.get_unconfirmed(
        PEER
    ) == (record,)


def test_delivered_message_excluded(storage):

    save_message(
        storage,
        status=MessageStatus.DELIVERED,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == ()


def test_pending_message_excluded(storage):

    save_message(
        storage,
        status=MessageStatus.PENDING,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == ()


def test_other_recipient_excluded(storage):

    save_message(
        storage,
        recipient=OTHER,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == ()


def test_incoming_message_excluded(storage):

    message = create_app_message(
        sender_node_id=PEER,
        recipient_node_id=LOCAL,
        content=b"Incoming message",
    )

    storage.save_incoming(message)

    assert storage.get_unconfirmed(
        PEER
    ) == ()


def test_only_unconfirmed_messages_selected(
    storage,
):

    expected = save_message(
        storage,
        number=1,
    )

    save_message(
        storage,
        number=2,
        status=MessageStatus.DELIVERED,
    )

    save_message(
        storage,
        number=3,
        status=MessageStatus.PENDING,
    )

    save_message(
        storage,
        number=4,
        recipient=OTHER,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == (expected,)


def test_oldest_messages_first(storage):

    second = save_message(
        storage,
        number=2,
        timestamp=2000,
    )

    first = save_message(
        storage,
        number=1,
        timestamp=1000,
    )

    third = save_message(
        storage,
        number=3,
        timestamp=3000,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == (
        first,
        second,
        third,
    )


def test_equal_timestamps_ordered_by_id(storage):

    second = save_message(
        storage,
        number=2,
    )

    first = save_message(
        storage,
        number=1,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == (
        first,
        second,
    )


def test_query_limit(storage):

    first = save_message(
        storage,
        number=1,
        timestamp=1000,
    )

    save_message(
        storage,
        number=2,
        timestamp=2000,
    )

    assert storage.get_unconfirmed(
        PEER,
        limit=1,
    ) == (first,)


def test_original_payload_preserved(storage):

    record = save_message(
        storage,
        timestamp=123456,
    )

    result = storage.get_unconfirmed(
        PEER
    )[0]

    assert result.to_payload() == (
        record.to_payload()
    )

    assert result.timestamp_ms == 123456

    assert result.direction == (
        MessageDirection.OUTGOING
    )


def test_query_does_not_change_status(storage):

    record = save_message(storage)

    storage.get_unconfirmed(PEER)

    current = storage.get(
        LOCAL,
        record.message_id,
    )

    assert current == record


def test_delivered_message_removed_from_retry_queue(
    storage,
):

    record = save_message(storage)

    assert len(
        storage.get_unconfirmed(PEER)
    ) == 1

    storage.set_outgoing_status(
        record.message_id,
        MessageStatus.DELIVERED,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == ()


def test_recovered_pending_message_selected(
    storage,
):

    record = save_message(
        storage,
        status=MessageStatus.PENDING,
    )

    assert storage.get_unconfirmed(
        PEER
    ) == ()

    assert storage.recover_pending() == 1

    records = storage.get_unconfirmed(
        PEER
    )

    assert len(records) == 1

    assert records[0].message_id == (
        record.message_id
    )

    assert records[0].status == (
        MessageStatus.UNCONFIRMED
    )


def test_unconfirmed_survives_restart(storage):

    record = save_message(storage)

    reopened = ApplicationMessageStorage(
        storage.path,
        LOCAL,
    )

    assert reopened.get_unconfirmed(
        PEER
    ) == (record,)


@pytest.mark.parametrize(
    "recipient",
    [
        b"",
        b"\x01" * 31,
        b"\x01" * 33,
        "invalid",
        None,
    ],
    ids=[
        "empty",
        "short",
        "long",
        "string",
        "none",
    ],
)
def test_invalid_recipient(
    storage,
    recipient,
):

    with pytest.raises(AppStorageError):

        storage.get_unconfirmed(
            recipient
        )


@pytest.mark.parametrize(
    "limit",
    [0, -1, 10001, True, 1.5, None],
)
def test_invalid_limit(storage, limit):

    with pytest.raises(AppStorageError):

        storage.get_unconfirmed(
            PEER,
            limit=limit,
        )
