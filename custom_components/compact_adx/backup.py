"""Give Home Assistant a consistent snapshot of pending ADX records."""

from __future__ import annotations

from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant

from .const import DOMAIN


async def async_pre_backup(hass: HomeAssistant) -> None:
    """Snapshot committed queues without pausing event ingestion."""
    for entry in hass.config_entries.async_entries(DOMAIN):
        if entry.state is ConfigEntryState.LOADED:
            await hass.async_add_executor_job(
                entry.runtime_data.queue.write_backup_snapshot
            )


async def async_post_backup(hass: HomeAssistant) -> None:
    """Keep the last point-in-time copy; ingestion already runs independently."""
