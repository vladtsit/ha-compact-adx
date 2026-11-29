from custom_components.compact_adx.queue import DurableQueue, QueueFullError


def test_queue_is_durable_and_commit_removes_only_batch(tmp_path):
    queue = DurableQueue(tmp_path / "queue.sqlite3", max_records=10)
    queue.initialize()
    queue.enqueue_many(
        [
            {"entity_id": "sensor.a", "state": "1"},
            {"entity_id": "sensor.b", "state": "2"},
        ]
    )
    ids, records = queue.fetch_batch(1)
    assert records == [{"entity_id": "sensor.a", "state": "1"}]
    assert queue.count() == 2

    queue.commit_batch(ids)
    ids, records = queue.fetch_batch(10)
    assert records == [{"entity_id": "sensor.b", "state": "2"}]
    assert queue.count() == 1
    queue.close()


def test_queue_refuses_capacity_overflow_atomically(tmp_path):
    queue = DurableQueue(tmp_path / "queue.sqlite3", max_records=1)
    queue.initialize()
    queue.enqueue_many([{"entity_id": "sensor.a", "state": "1"}])
    try:
        queue.enqueue_many([{"entity_id": "sensor.b", "state": "2"}])
    except QueueFullError:
        pass
    else:
        raise AssertionError("queue overflow was not rejected")
    assert queue.count() == 1


def test_queue_survives_reopen(tmp_path):
    path = tmp_path / "queue.sqlite3"
    writer = DurableQueue(path, max_records=10)
    writer.initialize()
    writer.enqueue_many([{"entity_id": "sensor.a", "state": "1"}])
    writer.close()

    reader = DurableQueue(path, max_records=10)
    reader.initialize()
    ids, records = reader.fetch_batch(10)
    assert len(ids) == 1
    assert records == [{"entity_id": "sensor.a", "state": "1"}]
    reader.commit_batch(ids)
    assert reader.count() == 0
