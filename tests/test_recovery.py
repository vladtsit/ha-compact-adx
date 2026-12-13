"""Event, recovery and delivery regression tests. All fixtures are synthetic."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from custom_components.compact_adx.api import CompactAdxClient, CompactAdxIngestError
from custom_components.compact_adx.queue import DurableQueue, QueueFullError
from custom_components.compact_adx.recovery import replay_series
from custom_components.compact_adx.sampler import CompactSampler, SamplerConfig

T = datetime(2026, 1, 1, tzinfo=UTC)
HEALTH = "sensor.home_sensor_health"
JOURNAL = "sensor.home_security_journal"


def sample(t, value, **attrs):
    return SimpleNamespace(
        last_updated=T + timedelta(seconds=t), state=value, attributes=attrs
    )


def test_numeric_restoration():
    s = CompactSampler(SamplerConfig())
    s.watch.add("sensor.temperature")
    last = None
    sequence = []
    for i, val in enumerate(["1", "unknown", "unknown", "unavailable", "1", "2"]):
        row = s.compact("sensor.temperature", val, {}, T + timedelta(seconds=i), last)
        if row:
            sequence.append(row["state"])
        last = val
    assert sequence == ["1", "unknown", "unavailable", "1"]


def test_same_count_different_devices():
    s = CompactSampler(SamplerConfig())
    s.health_keys = {"1": "binary_sensor.first", "2": "binary_sensor.second"}
    a = {"report": {"d": {"1": [0, "alarm", 2]}}}
    b = {"report": {"d": {"2": [0, "alarm", 2]}}}
    r = s.compact(HEALTH, "1", b, T, "1", a)
    assert r["attributes"]["cleared"] == ["binary_sensor.first"]
    assert r["attributes"]["issues"] == {"binary_sensor.second": ["alarm", 2]}
    assert not s.compact(HEALTH, "1", b, T + timedelta(minutes=30), "1", b)


def test_journal_whitelist():
    s = CompactSampler(SamplerConfig())
    old = {"records": {"a": {"status": "alarm"}}}
    new = {"records": {"a": {"status": "clear", "message": "private", "url": "secret"}}}
    r = s.compact(JOURNAL, "ready", new, T, "ready", old)
    assert r["attributes"]["changes"] == {"a": {"status": "clear"}}
    assert "private" not in str(r) and "secret" not in str(r)
    assert not s.compact(JOURNAL, "ready", new, T, "ready", new)


def test_replay_boundaries_and_short_alarm():
    s = CompactSampler(SamplerConfig())
    series = {
        HEALTH: [sample(-1, "0"), sample(1, "4"), sample(17, "0"), sample(60, "1")]
    }
    rows = replay_series(s, series, T, T + timedelta(minutes=1))
    assert [r["state"] for r in rows] == ["4", "0"]
    assert all(r["attributes"]["replayed"] for r in rows)


def test_own_and_private_entities_stay_private():
    s = CompactSampler(SamplerConfig())
    s.own = {"sensor.custom_metric"}
    assert not s.compact("sensor.custom_metric", "123", {}, T)
    assert not s.compact(
        "input_text.private", "abc", {}, T, "abc", {"mode": "password"}
    )


def test_minute_rollup_keeps_real_state_changes():
    e = "automation.fast"
    s = CompactSampler(SamplerConfig(rollups=(e,)))
    for i in [3, 20, 61]:
        assert not s.compact(
            e, "on", {"last_triggered": i}, T + timedelta(seconds=i), "on"
        )
    (r,) = s.rollups.drain(T + timedelta(seconds=61))
    assert r["state"] == "2" and r["attributes"]["first"] == 3
    assert r["attributes"]["last"] == 20
    assert s.compact(e, "off", {}, T + timedelta(seconds=63), "on")
    assert len(list(s.rollups.drain())) == 1
    assert not list(s.rollups.drain())


def test_retry_survives_restart(tmp_path):
    q = DurableQueue(tmp_path / "queue", 2)
    q.initialize()
    row = {"state": "1", "last_updated": T.isoformat()}
    q.enqueue_many([row])
    ids, _, retry = q.begin_batch(1)
    assert not retry
    q.close()
    q.initialize()
    assert q.begin_batch(1)[2]
    q.commit_batch(ids)
    q.enqueue_many([row])
    assert not q.begin_batch(1)[2]


def test_checkpoint_retained_during_interrupted_scan(tmp_path):
    q = DurableQueue(tmp_path / "queue", 2)
    q.initialize()
    q.enqueue_many([{"last_updated": T.isoformat()}])
    start = q.open_window()
    assert start == T.timestamp()
    q.enqueue_many([{"last_updated": (T + timedelta(seconds=1)).isoformat()}])
    with pytest.raises(QueueFullError):
        q.enqueue_many([{"last_updated": (T + timedelta(seconds=2)).isoformat()}])
    assert q.open_window() == start
    q.close_window()
    assert q.open_window() == start + 1


def test_existing_rows_only_removed_with_positive_match():
    c = CompactAdxClient(
        None, "https://example.invalid", "db", "events", "map", "t", "c", "s"
    )
    c._get_token = AsyncMock(return_value="token")
    old = {"entity_id": HEALTH, "state": "0", "last_updated": T.isoformat()}
    new = dict(old, state="4")
    cols = [{"ColumnName": k} for k in ("entity_id", "last_updated", "state")]
    c._post = AsyncMock(
        return_value={
            "Tables": [
                {
                    "Columns": cols,
                    "Rows": [[HEALTH, "2026-01-01T00:00:00.0000000Z", "0"]],
                }
            ]
        }
    )
    assert asyncio.run(c.filter_existing([old, new, new])) == [new]
    c._post = AsyncMock(return_value={})
    with pytest.raises(CompactAdxIngestError):
        asyncio.run(c.filter_existing([old]))


def test_startup_ignored_devices_before_registry_is_ready():
    s = CompactSampler(SamplerConfig())
    raw = {
        "report": {
            "issue_count": 0,
            "d": {"3": [0, "alarm", 2], "7": [0, "unavailable", 1]},
        }
    }
    row = s.compact(HEALTH, "0", raw, T)
    assert row["attributes"]["issues"] == {}
    assert row["attributes"]["initial"]
    assert s.compact(HEALTH, "0", raw, T + timedelta(seconds=30), "0", raw) is None


def test_archived_journal_tag_not_new_on_startup():
    s = CompactSampler(SamplerConfig())
    journal = {
        "records": {
            "past": {"archived": True, "level": "alarm"},
            "current": {"archived": False, "level": "warning"},
        }
    }
    row = s.compact(JOURNAL, "ready", journal, T)
    assert set(row["attributes"]["active"]) == {"current"}
    assert "changes" not in row["attributes"]


def test_uncertain_mapping_keeps_candidates():
    s = CompactSampler(SamplerConfig())
    raw = {
        "report": {
            "issue_count": 1,
            "d": {"3": [0, "alarm", 2], "7": [0, "unavailable", 1]},
        }
    }
    row = s.compact(HEALTH, "1", raw, T)
    assert row["attributes"]["mapping_incomplete"]
    assert len(row["attributes"]["candidates"]) == 2
