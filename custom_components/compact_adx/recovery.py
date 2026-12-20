"""Read bounded windows from Recorder without firing HA events."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from .diagnostic_events import MISSING, is_important
from .sampler import CompactSampler

LABELS = frozenset(
    {
        "compact_adx_watch",
        "power_always",
        "power_main",
        "power_local",
        "power_battery",
        "monitor_critical",
        "monitor_when_online",
        "monitor_paused",
        "monitor_excluded",
        "monitor_replace",
        "security_perimeter",
        "security_motion",
        "security_safety",
    }
)


def refresh_scope(hass, sampler):
    """Use registry labels. Do not query the registry on every state event."""
    from collections.abc import Mapping

    from homeassistant.helpers import device_registry as dr
    from homeassistant.helpers import entity_registry as er

    entries = dr.async_get(hass).devices
    if isinstance(entries, Mapping):
        entries = entries.values()
    devices = {d.id for d in entries if d.labels and LABELS.intersection(d.labels)}
    entities = er.async_get(hass).entities
    sampler.own = {
        e.entity_id for e in entities.values() if e.platform == "compact_adx"
    }
    sampler.watch = {
        e.entity_id
        for e in entities.values()
        if not e.disabled_by
        and (e.device_id in devices or (e.labels and LABELS.intersection(e.labels)))
    }
    sampler.watch.update(sampler.health_keys.values())


def get_health_keys(hass):
    """Resolve the current health registry when this optional template is installed."""
    import json

    from homeassistant.helpers.template import Template

    result = {}
    for entity in hass.states.async_entity_ids("sensor"):
        if not entity.endswith("_sensor_health"):
            continue
        if not hass.states.get(entity).attributes.get("report"):
            continue
        name = entity.partition(".")[2]
        if not name.replace("_", "").isalnum():
            continue
        template = Template(
            "{% from '" + name + ".jinja' import registry %}{{ registry() }}", hass
        )
        data = template.async_render(parse_result=False)
        result.update(
            {str(d["code"]): d["key"] for d in json.loads(data) if d["monitored"]}
        )
    return result


def selection(hass, sampler):
    refresh_scope(hass, sampler)
    candidates = sampler.watch | {
        e for e in hass.states.async_entity_ids() if is_important(e)
    }
    return sorted(
        e
        for e in candidates
        if sampler._entity_matches(e)
        and e not in sampler.own
        and not e.endswith("_legacy_nodered")
    )


def replay_series(sampler, series, start, end):
    """Skip Recorder's synthetic initial value and use it only as a baseline."""
    result = []
    for entity, events in series.items():
        prev = None
        for state in events:
            if start <= state.last_updated < end:
                row = sampler.compact(
                    entity,
                    state.state,
                    state.attributes,
                    state.last_updated,
                    prev.state if prev is not None else None,
                    prev.attributes if prev is not None else None,
                    replay=True,
                )
                if row:
                    result.append(row)
            prev = state
    return sorted(result, key=lambda r: datetime.fromisoformat(r["last_updated"]))


def _read(hass, config, keys, ids, start, end):
    from homeassistant.components.recorder.history import get_significant_states

    # A one-second lead-in keeps the synthetic window-start row out of replay.
    history = get_significant_states(
        hass,
        start - timedelta(seconds=1),
        end,
        entity_ids=ids,
        include_start_time_state=True,
        significant_changes_only=False,
        minimal_response=False,
        no_attributes=False,
    )
    s = CompactSampler(config)
    s.watch = set(ids)
    s.health_keys = keys
    return replay_series(s, history, start, end)


async def recover(runtime):
    from homeassistant.components.recorder import get_instance

    rec = get_instance(runtime.hass)
    await rec.async_block_till_done()
    ids = selection(runtime.hass, runtime.sampler)
    stop = runtime.started_at
    earliest = stop - timedelta(minutes=runtime.recovery_minutes)
    cursor = datetime.fromtimestamp(runtime.cursor, UTC)
    start = max(earliest, cursor - timedelta(seconds=5))
    if cursor < earliest:
        runtime.gaps += 1
        runtime.audit("truncated", start=cursor.isoformat(), end=earliest.isoformat())
    count = 0
    while start < stop:
        end = min(start + timedelta(minutes=10), stop)
        for i in range(0, len(ids), 80):
            rows = await rec.async_add_executor_job(
                _read,
                runtime.hass,
                runtime.sampler.config,
                runtime.sampler.health_keys,
                ids[i : i + 80],
                start,
                end,
            )
            if rows:
                await runtime.hass.async_add_executor_job(
                    runtime.queue.enqueue_many, rows
                )
                count += len(rows)
        start = end
    return count


def mark_restorations(rows, history):
    """Keep initial snapshot semantics, add only Recorder-confirmed transitions."""
    for row in rows:
        at = datetime.fromisoformat(row["last_updated"])
        for event in reversed(history.get(row["entity_id"], ())):
            if event.last_updated >= at:
                continue
            if event.state in MISSING:
                row["attributes"]["availability"] = "restored"
            break


def _initial_history(hass, rows):
    from homeassistant.components.recorder.history import get_significant_states

    times = [datetime.fromisoformat(row["last_updated"]) for row in rows]
    history = get_significant_states(
        hass,
        min(times) - timedelta(seconds=1),
        max(times),
        entity_ids=sorted({row["entity_id"] for row in rows}),
        include_start_time_state=True,
        significant_changes_only=False,
        minimal_response=False,
        no_attributes=False,
    )
    mark_restorations(rows, history)


async def annotate_initial(runtime, records):
    """Enrich valid first readings off the event loop, before their first send."""
    from homeassistant.components.recorder import get_instance

    groups = {}
    for row in records:
        attrs = row["attributes"]
        if (
            attrs.get("initial")
            and not attrs.get("replayed")
            and row["state"] not in MISSING
            and "availability" not in attrs
        ):
            # Bound even a backlog spanning several restarts to one minute/query.
            groups.setdefault(row["last_updated"][:16], []).append(row)
    if not groups:
        return
    try:
        rec = get_instance(runtime.hass)
        await rec.async_block_till_done()
        for rows in groups.values():
            await rec.async_add_executor_job(_initial_history, runtime.hass, rows)
    except Exception as exc:
        # A Recorder outage should not prevent delivery of the original readings.
        runtime.gaps += 1
        runtime.audit("baseline_failed", error=type(exc).__name__)
