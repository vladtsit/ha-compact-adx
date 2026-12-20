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


def test_reloaded_key_with_unchanged_count_and_clear():
    s = CompactSampler(SamplerConfig())
    old = {"report": {"d": {"1": [0, "stale", 1]}, "issue_count": 1}}
    keys = {"1": "sensor.room_a"}
    s.health_keys = {"1": "sensor.room_b"}
    attrs = s.compact(HEALTH, "1", old, T, "1", old, previous_keys=keys)["attributes"]
    assert attrs["issues"] == {"sensor.room_b": ["stale", 1]}
    assert attrs["cleared"] == ["sensor.room_a"]
    clear = {"report": {"d": {}, "issue_count": 0}}
    assert s.compact(HEALTH, "0", clear, T, "1", old)["attributes"]["cleared"] == [
        "sensor.room_b"
    ]


def test_new_code_without_mapping_not_lost_or_announced():
    s = CompactSampler(SamplerConfig())
    s.health_keys = {"1": "sensor.a"}
    old = {"report": {"d": {"1": [0, "stale", 1]}, "issue_count": 1}}
    new = {"report": {"d": {"2": [0, "alarm", 2]}, "issue_count": 1}}
    attrs = s.compact(HEALTH, "1", new, T, "1", old)["attributes"]
    assert attrs["mapping_incomplete"] and attrs["issues"] == {}
    assert attrs["candidates"] == {"2": ["alarm", 2]}
    assert not attrs.get("cleared")
    clear = {"report": {"issue_count": 0}}
    attrs = s.compact(HEALTH, "0", clear, T, "1", new)["attributes"]
    assert attrs["cleared_candidates"] == ["2"]
    assert not s.compact(HEALTH, "unavailable", {}, T, "1", old)["attributes"].get(
        "cleared"
    )


@pytest.mark.parametrize(
    "entity", ["sensor.home_catalog_health", "sensor.home_catalog_issues"]
)
def test_catalog_composition_same_count(entity):
    s = CompactSampler(SamplerConfig())
    a = {"issues": ["missing/4", "missing/1"]}
    b = {"issues": ["missing/1", "invalid/sensor.test"], "notes": "private"}
    first = s.compact(entity, "2", a, T)["attributes"]
    assert first == {"issues": ["missing/1", "missing/4"], "initial": True}
    assert not s.compact(entity, "2", {"issues": a["issues"][::-1]}, T, "2", a)
    row = s.compact(entity, "2", b, T, "2", a)
    assert row["attributes"] == {
        "issues": sorted(b["issues"]),
        "cleared": ["missing/4"],
    }
    assert not s.compact(entity, "2", b, T, "2", b)
    bad = s.compact(entity, "2", {"issues": ["private message"]}, T, "2", b)
    assert bad["attributes"] == {"composition_incomplete": True}
    assert s.compact(entity, "0", {"issues": []}, T, "2", b)["attributes"][
        "cleared"
    ] == sorted(b["issues"])


def test_labeled_channel_and_initial_baseline():
    from custom_components.compact_adx.recovery import LABELS, mark_restorations

    assert "compact_adx_watch" in LABELS
    s = CompactSampler(SamplerConfig())
    e = "sensor.voltage"
    assert not s.compact(e, "unavailable", {}, T, "230")
    s.watch.add(e)
    assert s.compact(e, "unavailable", {}, T, "230")["attributes"] == {
        "availability": "missing"
    }
    for history, restored in (
        ([], False),
        ([sample(-1, "230")], False),
        ([sample(-2, "unknown"), sample(-1, "230")], False),
        ([sample(-1, "unknown"), sample(0, "230")], True),
        ([sample(1, "unavailable")], False),
        ([sample(-1, "unavailable"), sample(1, "230")], True),
    ):
        row = s.compact(e, "230", {}, T)
        mark_restorations([row], {e: history})
        assert row["attributes"]["initial"]
        assert (row["attributes"].get("availability") == "restored") == restored


def test_stale_registry_cannot_confirm_matching_count():
    s = CompactSampler(SamplerConfig())
    s.health_keys = {"1": "sensor.room"}
    raw = {
        "report": {
            "monitored_count": 2,
            "issue_count": 1,
            "d": {"1": [0, "stale", 1], "3": [0, "stale", 1]},
        }
    }
    attrs = s.compact(HEALTH, "1", raw, T)["attributes"]
    assert attrs["mapping_incomplete"] and not attrs["issues"]
    assert set(attrs["candidates"]) == {"sensor.room", "3"}


def test_initial_recorder_lookup_and_failure(monkeypatch):
    import sys
    from unittest.mock import Mock

    from custom_components.compact_adx.recovery import annotate_initial

    e = "sensor.test"
    history = Mock(return_value={e: [sample(-1, "unknown")]})
    recorder = SimpleNamespace(
        async_block_till_done=AsyncMock(),
        async_add_executor_job=AsyncMock(side_effect=lambda fn, *args: fn(*args)),
    )
    monkeypatch.setitem(
        sys.modules,
        "homeassistant.components.recorder",
        SimpleNamespace(get_instance=lambda hass: recorder),
    )
    monkeypatch.setitem(
        sys.modules,
        "homeassistant.components.recorder.history",
        SimpleNamespace(get_significant_states=history),
    )
    rt = SimpleNamespace(hass=object(), gaps=0, audit=Mock())
    s = CompactSampler(SamplerConfig())
    s.watch.add(e)
    snapshot = s.compact(e, "10", {}, T)
    unchanged = s.compact(e, "11", {}, T + timedelta(seconds=61), "10")
    asyncio.run(annotate_initial(rt, [snapshot, unchanged]))
    assert snapshot["attributes"] == {"initial": True, "availability": "restored"}
    assert unchanged["attributes"] == {}
    assert history.call_args.args[1:] == (T - timedelta(seconds=1), T)
    assert history.call_args.kwargs["entity_ids"] == [e]
    history.side_effect = RuntimeError("unavailable")
    row = s.compact(e, "20", {}, T)
    asyncio.run(annotate_initial(rt, [row]))
    assert row["attributes"] == {"initial": True}
    assert rt.gaps == 1
    rt.audit.assert_called_once_with("baseline_failed", error="RuntimeError")
