import shutil
import sqlite3
from contextlib import closing

import pytest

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


def test_upgrade_reads_uncheckpointed_legacy_wal(tmp_path):
    legacy_path = tmp_path / ".storage" / "queue.sqlite3"
    live_path = tmp_path / ".cache" / "queue.sqlite3"
    legacy = DurableQueue(legacy_path, max_records=10)
    legacy.initialize()

    with closing(sqlite3.connect(legacy_path)) as writer:
        writer.execute("INSERT INTO pending (payload) VALUES ('{\"state\":\"1\"}')")
        writer.commit()
        assert legacy_path.with_suffix(".sqlite3-wal").stat().st_size > 0

        upgraded = DurableQueue(live_path, max_records=10, backup_path=legacy_path)
        upgraded.initialize()
        assert upgraded.fetch_batch(10)[1] == [{"state": "1"}]

    upgraded.enqueue_many([{"state": "2"}])
    upgraded.initialize()
    assert upgraded.fetch_batch(10)[1] == [{"state": "1"}, {"state": "2"}]


def test_backup_snapshot_restores_without_sidecars(tmp_path):
    live_path = tmp_path / ".cache" / "queue.sqlite3"
    backup_path = tmp_path / ".storage" / "queue.sqlite3"
    live = DurableQueue(live_path, max_records=10, backup_path=backup_path)
    live.initialize()

    with closing(sqlite3.connect(live_path)) as writer:
        writer.execute("INSERT INTO pending (payload) VALUES ('{\"state\":\"1\"}')")
        writer.commit()
        assert live_path.with_suffix(".sqlite3-wal").stat().st_size > 0
        live.write_backup_snapshot()

    live.enqueue_many([{"state": "2"}])
    assert live.count() == 2
    assert list(backup_path.parent.iterdir()) == [backup_path]

    restored_backup = tmp_path / "restore" / ".storage" / "queue.sqlite3"
    restored_backup.parent.mkdir(parents=True)
    shutil.copyfile(backup_path, restored_backup)
    restored_live = tmp_path / "restore" / ".cache" / "queue.sqlite3"
    restored = DurableQueue(restored_live, max_records=10, backup_path=restored_backup)
    restored.initialize()
    assert restored.fetch_batch(10)[1] == [{"state": "1"}]
    assert list(restored_backup.parent.iterdir()) == [restored_backup]


def test_failed_snapshot_preserves_previous_backup(tmp_path):
    backup_path = tmp_path / ".storage" / "queue.sqlite3"
    live_path = tmp_path / ".cache" / "queue.sqlite3"
    live = DurableQueue(live_path, max_records=10, backup_path=backup_path)
    live.initialize()
    live.enqueue_many([{"state": "1"}])
    live.write_backup_snapshot()
    old_snapshot = backup_path.read_bytes()

    live_path.unlink()
    with pytest.raises(sqlite3.OperationalError):
        live.write_backup_snapshot()

    assert backup_path.read_bytes() == old_snapshot
    assert list(backup_path.parent.iterdir()) == [backup_path]
