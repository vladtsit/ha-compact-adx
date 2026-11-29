"""Diagnostics for Compact ADX."""

from __future__ import annotations

from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant

from .runtime import CompactAdxRuntime


async def async_get_config_entry_diagnostics(
    hass: HomeAssistant, entry: ConfigEntry[CompactAdxRuntime]
) -> dict[str, Any]:
    """Return redacted runtime diagnostics."""
    safe_data = {
        key: value
        for key, value in entry.data.items()
        if key not in {"client_secret", "client_id", "tenant_id"}
    }
    return {
        "entry": safe_data,
        "options": dict(entry.options),
        "runtime": await entry.runtime_data.async_snapshot(),
    }
