"""Diagnostic sensors for Compact ADX."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .runtime import CompactAdxRuntime


@dataclass(frozen=True, kw_only=True)
class CompactAdxSensorDescription(SensorEntityDescription):
    """Compact ADX diagnostics description."""

    value_fn: Callable[[dict[str, Any]], Any]


DESCRIPTIONS = (
    CompactAdxSensorDescription(
        key="last_event",
        translation_key="last_event",
        icon="mdi:clock",
        device_class=SensorDeviceClass.TIMESTAMP,
        value_fn=lambda data: data["last_event"],
    ),
    CompactAdxSensorDescription(
        key="oldest",
        translation_key="oldest",
        icon="mdi:counter",
        native_unit_of_measurement="s",
        value_fn=lambda data: data["oldest"],
    ),
    CompactAdxSensorDescription(
        key="dropped",
        translation_key="dropped",
        icon="mdi:counter",
        native_unit_of_measurement="records",
        value_fn=lambda data: data["dropped"],
    ),
    CompactAdxSensorDescription(
        key="recovered",
        translation_key="recovered",
        icon="mdi:counter",
        native_unit_of_measurement="records",
        value_fn=lambda data: data["recovered"],
    ),
    CompactAdxSensorDescription(
        key="last_scan",
        translation_key="last_scan",
        icon="mdi:clock",
        device_class=SensorDeviceClass.TIMESTAMP,
        value_fn=lambda data: data["last_scan"],
    ),
    CompactAdxSensorDescription(
        key="gaps",
        translation_key="gaps",
        icon="mdi:counter",
        native_unit_of_measurement="records",
        value_fn=lambda data: data["gaps"],
    ),
    CompactAdxSensorDescription(
        key="duplicates",
        translation_key="duplicates",
        icon="mdi:counter",
        native_unit_of_measurement="records",
        value_fn=lambda data: data["duplicates"],
    ),
    CompactAdxSensorDescription(
        key="queued_records",
        translation_key="queued_records",
        icon="mdi:tray-full",
        native_unit_of_measurement="records",
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda data: data["queued_records"],
    ),
    CompactAdxSensorDescription(
        key="records_sent",
        translation_key="records_sent",
        icon="mdi:counter",
        native_unit_of_measurement="records",
        state_class=SensorStateClass.TOTAL_INCREASING,
        value_fn=lambda data: data["records_sent"],
    ),
    CompactAdxSensorDescription(
        key="queue_bytes",
        translation_key="queue_bytes",
        icon="mdi:database",
        device_class=SensorDeviceClass.DATA_SIZE,
        native_unit_of_measurement="B",
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda data: data["queue_bytes"],
    ),
    CompactAdxSensorDescription(
        key="last_success",
        translation_key="last_success",
        icon="mdi:check-circle",
        device_class=SensorDeviceClass.TIMESTAMP,
        value_fn=lambda data: data["last_success"],
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry[CompactAdxRuntime],
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up diagnostic sensors."""
    runtime = entry.runtime_data
    async_add_entities(
        CompactAdxDiagnosticSensor(runtime, entry, description)
        for description in DESCRIPTIONS
    )


class CompactAdxDiagnosticSensor(SensorEntity):
    """Expose bounded runtime health information."""

    _attr_has_entity_name = True
    _attr_should_poll = True

    def __init__(
        self,
        runtime: CompactAdxRuntime,
        entry: ConfigEntry,
        description: CompactAdxSensorDescription,
    ) -> None:
        self.runtime = runtime
        self.entity_description = description
        self._attr_unique_id = f"{entry.entry_id}_{description.key}"
        self._attr_suggested_object_id = f"compact_adx_{description.key}"
        self._snapshot: dict[str, Any] = {}
        self._remove_listener: Callable[[], None] | None = None

    @property
    def native_value(self):
        """Return the current diagnostic value."""
        return self.entity_description.value_fn(self._snapshot)

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Expose compact non-secret runtime detail."""
        return {
            "last_error": self._snapshot.get("last_error"),
            "accepting_events": self._snapshot.get("accepting_events"),
            "tracked_entities": self._snapshot.get("tracked_entities"),
            "catalog_entities": self._snapshot.get("watched"),
            "health_keys": self._snapshot.get("health_keys"),
        }

    async def async_update(self) -> None:
        """Refresh this low-cost local snapshot."""
        self._snapshot = await self.runtime.async_snapshot()

    async def async_added_to_hass(self) -> None:
        """Refresh on worker activity."""
        if self.entity_description.key in (
            "queued_records",
            "records_sent",
            "queue_bytes",
            "last_success",
        ):
            self._remove_listener = self.runtime.async_add_update_listener(
                self._async_runtime_update
            )
        await self.async_update()

    async def async_will_remove_from_hass(self) -> None:
        """Remove runtime callback."""
        if self._remove_listener:
            self._remove_listener()

    def _async_runtime_update(self) -> None:
        self.hass.async_create_task(self._async_refresh_and_write())

    async def _async_refresh_and_write(self) -> None:
        await self.async_update()
        self.async_write_ha_state()
