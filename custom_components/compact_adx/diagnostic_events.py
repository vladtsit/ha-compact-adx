"""Compact changes only. Never copy journal messages or arbitrary HA attributes."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

MISSING = {"unknown", "unavailable"}
IMPORTANT = (
    "input_boolean.",
    "timer.",
    "alarm_control_panel.",
    "binary_sensor.",
    "button.",
    "group.",
    "input_datetime.",
    "event.",
)


def is_diagnostic(entity):
    return entity.startswith("sensor.") and entity.endswith(
        ("_sensor_health", "_catalog_health", "_security_journal")
    )


def is_important(entity):
    return (
        entity.startswith(IMPORTANT)
        or is_diagnostic(entity)
        or entity.endswith("_main_switch")
        or "_last_run_" in entity
        or entity.endswith(
            (
                "_intrusion_first_sensor",
                "_attempt_report",
                "_pressure_status",
                "_pressure_reason",
            )
        )
    )


def _mapping(value):
    return value if isinstance(value, Mapping) else {}


def _issues(report, keys):
    result = {}
    for code, row in _mapping(report.get("d")).items():
        if not isinstance(row, (list, tuple)) or len(row) < 3:
            continue
        if keys and code not in keys:
            continue
        if row[2] or row[1] not in ("ok", "power_off", "ignored"):
            result[keys.get(code, code)] = [row[1], row[2]]
    return result


def _health(attrs, keys):
    report = _mapping(attrs.get("report"))
    data = {
        k: report[k]
        for k in (
            "version",
            "level",
            "recovered",
            "pending_count",
            "battery_count",
            "power_off_count",
            "power_warming_count",
        )
        if k in report
    }
    data["issues"] = _issues(report, keys)
    if report.get("b"):
        data["low"] = sorted(keys.get(k, k) for k in _mapping(report["b"]))
    return data


def _journal(attrs):
    fields = ("status", "level", "closed_at", "card_removed", "archived", "updated_at")
    return {
        str(tag): {k: r[k] for k in fields if k in r}
        for tag, r in _mapping(attrs.get("records")).items()
        if tag and isinstance(r, Mapping)
    }


def diagnostic_delta(
    entity: str,
    attrs: Mapping[str, Any],
    old: Mapping[str, Any],
    initial: bool,
    keys: dict[str, str],
):
    """Return a meaningful delta or None. 'ready' alone is not a journal event."""
    if entity.endswith("_sensor_health") and entity.startswith("sensor."):
        current = _health(attrs, keys)
        prior = _health(old, keys)
        if not initial and current == prior:
            return None
        return dict(
            current,
            reason=attrs.get("reason"),
            cleared=sorted(prior["issues"].keys() - current["issues"].keys()),
        )
    if entity.endswith("_security_journal") and entity.startswith("sensor."):
        current, prior = _journal(attrs), _journal(old)
        if initial:
            latest = max(
                (v.get("updated_at", 0) or 0 for v in current.values()), default=0
            )
            return {
                "revision": attrs.get("revision"),
                "initial": True,
                "changes": {
                    k: r
                    for k, r in current.items()
                    if latest and r.get("updated_at") == latest
                },
            }
        if current == prior:
            return None
        return {
            "revision": attrs.get("revision"),
            "changes": {k: r for k, r in current.items() if prior.get(k) != r},
            "removed": sorted(prior.keys() - current.keys()),
        }
    return None
