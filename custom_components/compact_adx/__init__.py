"""The Compact ADX integration."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Final

from .const import (
    CONF_ATTRIBUTES,
    CONF_AVAILABILITY,
    CONF_BATCH_SIZE,
    CONF_CLIENT_ID,
    CONF_CLIENT_SECRET,
    CONF_CLUSTER_URI,
    CONF_DATABASE,
    CONF_EXCLUDE_DOMAINS,
    CONF_EXCLUDE_ENTITIES,
    CONF_EXCLUDE_ENTITY_GLOBS,
    CONF_FLUSH_INTERVAL,
    CONF_INCLUDE_DOMAINS,
    CONF_INCLUDE_ENTITY_GLOBS,
    CONF_MAPPING,
    CONF_MAX_BUFFER_RECORDS,
    CONF_MAX_QUEUE_RECORDS,
    CONF_RECOVERY,
    CONF_RETRY_INITIAL,
    CONF_RETRY_MAX,
    CONF_ROLLUPS,
    CONF_SAMPLE_INTERVAL,
    CONF_TABLE,
    CONF_TENANT_ID,
    DEFAULT_ATTRIBUTES,
    DEFAULT_BATCH_SIZE,
    DEFAULT_EXCLUDE_ENTITIES,
    DEFAULT_EXCLUDE_ENTITY_GLOBS,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAPPING,
    DEFAULT_MAX_BUFFER_RECORDS,
    DEFAULT_MAX_QUEUE_RECORDS,
    DEFAULT_RECOVERY,
    DEFAULT_RETRY_INITIAL,
    DEFAULT_RETRY_MAX,
    DEFAULT_SAMPLE_INTERVAL,
    DEFAULT_TABLE,
    DOMAIN,
)
from .rollup import DEFAULT_ROLLUPS

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import HomeAssistant

    from .runtime import CompactAdxRuntime

PLATFORMS: Final = ["sensor"]


def _csv(value: object) -> tuple[str, ...]:
    if isinstance(value, (list, tuple, set, frozenset)):
        return tuple(str(item).strip() for item in value if str(item).strip())
    return tuple(item.strip() for item in str(value or "").split(",") if item.strip())


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up Compact ADX from a config entry."""
    from homeassistant.helpers.aiohttp_client import async_get_clientsession

    from .api import CompactAdxClient
    from .queue import DurableQueue
    from .runtime import CompactAdxRuntime
    from .sampler import CompactSampler, SamplerConfig

    client = CompactAdxClient(
        async_get_clientsession(hass),
        entry.data[CONF_CLUSTER_URI],
        entry.data[CONF_DATABASE],
        entry.data.get(CONF_TABLE, DEFAULT_TABLE),
        entry.data.get(CONF_MAPPING, DEFAULT_MAPPING),
        entry.data[CONF_TENANT_ID],
        entry.data[CONF_CLIENT_ID],
        entry.data[CONF_CLIENT_SECRET],
    )
    options = entry.options
    queue_name = f"{entry.entry_id}.sqlite3"
    queue = DurableQueue(
        # HA excludes the contents of .cache from its Core archives.
        Path(hass.config.path(".cache", DOMAIN, queue_name)),
        int(options.get(CONF_MAX_QUEUE_RECORDS, DEFAULT_MAX_QUEUE_RECORDS)),
        backup_path=Path(hass.config.path(".storage", DOMAIN, queue_name)),
    )
    sampler = CompactSampler(
        SamplerConfig(
            availability=options.get(CONF_AVAILABILITY, True),
            rollups=_csv(options.get(CONF_ROLLUPS, DEFAULT_ROLLUPS)),
            sample_interval=int(
                options.get(CONF_SAMPLE_INTERVAL, DEFAULT_SAMPLE_INTERVAL)
            ),
            include_domains=frozenset(_csv(options.get(CONF_INCLUDE_DOMAINS))),
            exclude_domains=frozenset(_csv(options.get(CONF_EXCLUDE_DOMAINS))),
            include_entity_globs=_csv(options.get(CONF_INCLUDE_ENTITY_GLOBS)),
            exclude_entity_globs=_csv(
                options.get(
                    CONF_EXCLUDE_ENTITY_GLOBS,
                    ",".join(DEFAULT_EXCLUDE_ENTITY_GLOBS),
                )
            ),
            exclude_entities=frozenset(
                (*DEFAULT_EXCLUDE_ENTITIES, *_csv(options.get(CONF_EXCLUDE_ENTITIES)))
            ),
            attributes=frozenset(
                _csv(options.get(CONF_ATTRIBUTES, DEFAULT_ATTRIBUTES))
            ),
        )
    )
    runtime = CompactAdxRuntime(
        hass,
        entry,
        client,
        queue,
        sampler,
        int(options.get(CONF_FLUSH_INTERVAL, DEFAULT_FLUSH_INTERVAL)),
        int(options.get(CONF_BATCH_SIZE, DEFAULT_BATCH_SIZE)),
        int(options.get(CONF_MAX_BUFFER_RECORDS, DEFAULT_MAX_BUFFER_RECORDS)),
        int(options.get(CONF_RETRY_INITIAL, DEFAULT_RETRY_INITIAL)),
        int(options.get(CONF_RETRY_MAX, DEFAULT_RETRY_MAX)),
    )
    runtime.recovery_minutes = int(options.get(CONF_RECOVERY, DEFAULT_RECOVERY))
    await runtime.async_start()
    entry.runtime_data = runtime
    entry.async_on_unload(entry.add_update_listener(async_reload_entry))
    try:
        await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    except Exception:
        await runtime.async_stop()
        raise
    return True


async def async_unload_entry(
    hass: HomeAssistant, entry: ConfigEntry[CompactAdxRuntime]
) -> bool:
    """Unload Compact ADX."""
    unloaded = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unloaded:
        await entry.runtime_data.async_stop()
    return unloaded


async def async_reload_entry(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Reload after option changes."""
    await hass.config_entries.async_reload(entry.entry_id)
