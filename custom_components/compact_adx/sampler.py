"""Compact Home Assistant state records."""

from __future__ import annotations

import fnmatch
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Any

from .const import (
    DEFAULT_ATTRIBUTES,
    DEFAULT_EXCLUDE_ENTITIES,
    DEFAULT_SAMPLED_DOMAINS,
)
from .diagnostic_events import MISSING, diagnostic_delta, is_diagnostic, is_important
from .rollup import Rollups


@dataclass(slots=True)
class SamplerConfig:
    """Sampling and filtering configuration."""

    availability: bool = True
    rollups: tuple[str, ...] = ()
    sample_interval: int = 60
    include_domains: frozenset[str] = field(default_factory=frozenset)
    exclude_domains: frozenset[str] = field(default_factory=frozenset)
    include_entity_globs: tuple[str, ...] = ()
    exclude_entity_globs: tuple[str, ...] = ()
    exclude_entities: frozenset[str] = field(
        default_factory=lambda: frozenset(DEFAULT_EXCLUDE_ENTITIES)
    )
    attributes: frozenset[str] = field(
        default_factory=lambda: frozenset(DEFAULT_ATTRIBUTES)
    )
    sampled_domains: frozenset[str] = DEFAULT_SAMPLED_DOMAINS


class CompactSampler:
    """Keep one small timestamp per entity and emit compact ADX rows."""

    def __init__(self, config: SamplerConfig) -> None:
        self.config = config
        self.rollups = Rollups()
        self.watch: set[str] = set()
        self.health_keys: dict[str, str] = {}
        self.own: set[str] = set()
        self._last_sampled: dict[str, float] = {}

    @property
    def tracked_entities(self) -> int:
        """Return the number of entities with sampling state."""
        return len(self._last_sampled)

    def compact(
        self,
        entity_id: str,
        state: str,
        attributes: Mapping[str, Any],
        last_updated: datetime,
        previous_state: str | None = None,
        previous_attributes: Mapping[str, Any] | None = None,
        *,
        replay: bool = False,
        previous_keys: dict[str, str] | None = None,
    ) -> dict[str, Any] | None:
        """Return one compact row or None when the event is filtered."""
        if not self._entity_matches(entity_id):
            return None
        if not state or entity_id in self.own:
            return None
        if entity_id.startswith("input_text.") and (
            "password"
            in (attributes.get("mode"), (previous_attributes or {}).get("mode"))
        ):
            return None

        domain = entity_id.partition(".")[0]
        numeric = _is_numeric(state)
        timestamp_value = _is_timestamp_value(state, attributes)
        sampled = numeric or timestamp_value or domain in self.config.sampled_domains

        initial = previous_state is None
        important = is_important(entity_id)
        watch = important or entity_id in self.watch
        transition = previous_state != state
        missing = state in MISSING
        edge = (
            watch
            and self.config.availability
            and transition
            and (missing or previous_state in MISSING)
        )
        if missing and not edge:
            return None
        delta = diagnostic_delta(
            entity_id,
            attributes,
            previous_attributes or {},
            initial,
            self.health_keys,
            previous_keys,
        )
        force = (
            edge
            or delta is not None
            or (important and transition)
            or (initial and watch and not replay)
        )
        if is_diagnostic(entity_id) and not force:
            return None
        previous_state = "" if previous_state is None else previous_state
        previous_attributes = previous_attributes or {}
        state_changed = previous_state != state
        execution_changed = domain in {"automation", "script"} and str(
            attributes.get("last_triggered") or ""
        ) != str(previous_attributes.get("last_triggered") or "")
        categorical_transition = state_changed and not numeric and not timestamp_value

        if replay and not (force or (watch and categorical_transition)):
            return None
        if entity_id in self.config.rollups and domain == "automation":
            if (
                not replay
                and execution_changed
                and not initial
                and attributes.get("last_triggered")
            ):
                self.rollups.add(
                    entity_id,
                    last_updated,
                    _json_safe_value(attributes["last_triggered"]),
                )
            if not transition:
                return None

        timestamp = last_updated.timestamp()
        interval_elapsed = (
            timestamp - self._last_sampled.get(entity_id, float("-inf"))
            >= self.config.sample_interval
        )
        if not (
            force
            or execution_changed
            or domain == "event"
            or categorical_transition
            or sampled
            and interval_elapsed
        ):
            return None

        self._last_sampled[entity_id] = timestamp
        compact_attributes = {
            key: _json_safe_value(attributes[key])
            for key in self.config.attributes
            if key in attributes and attributes[key] is not None
        }
        if is_diagnostic(entity_id):
            compact_attributes = _json_safe_value(delta or {})
        if edge:
            compact_attributes["availability"] = "missing" if missing else "restored"
        if watch and initial:
            compact_attributes["initial"] = True
        if replay:
            compact_attributes["replayed"] = True
        return {
            "entity_id": entity_id,
            "state": state,
            "attributes": compact_attributes,
            "last_changed": None,
            "last_updated": last_updated.isoformat().replace("+00:00", "Z"),
            "context": None,
        }

    def _entity_matches(self, entity_id: str) -> bool:
        if entity_id in self.config.exclude_entities:
            return False
        if _matches_any(entity_id, self.config.exclude_entity_globs):
            return False

        domain = entity_id.partition(".")[0]
        if domain in self.config.exclude_domains:
            return False
        if self.config.include_domains and domain not in self.config.include_domains:
            return False
        return not (
            self.config.include_entity_globs
            and not _matches_any(entity_id, self.config.include_entity_globs)
        )


def _matches_any(entity_id: str, patterns: tuple[str, ...]) -> bool:
    return any(fnmatch.fnmatchcase(entity_id, pattern) for pattern in patterns)


def _is_numeric(value: str) -> bool:
    try:
        float(value)
    except ValueError:
        return False
    return True


def _is_timestamp_value(value: str, attributes: Mapping[str, Any]) -> bool:
    return (
        attributes.get("device_class") == "timestamp"
        or len(value) > 10
        and value[4:5] == "-"
        and value[10:11] == "T"
    )


def _json_safe_value(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Mapping):
        return {str(key): _json_safe_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_json_safe_value(item) for item in value]
    return value
