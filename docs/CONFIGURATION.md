# Configuration

## Credentials

Open **Settings → Devices & services → Compact ADX**, open the entry menu, and
choose **Reconfigure**. Enter the Tenant ID, Application/client ID, and the full
replacement client secret, then submit. The client secret is intentionally not
displayed or pre-filled.

The flow validates the replacement credentials before saving and reloads the
entry. It does not change the cluster, database, table, or ingestion mapping,
which keeps the existing durable queue pointed at the same destination.

## Filters

Filter strings are comma-separated.

- `include_domains`: `sensor, binary_sensor`
- `exclude_domains`: `update, event`
- `include_entity_globs`: `sensor.power_*, binary_sensor.*_motion`
- `exclude_entity_globs`: `sensor.*_last_seen, event.camera_*`
- `exclude_entities`: exact entity IDs

Include and exclude behavior:

1. Exact/glob exclusions always win.
2. Included domains restrict other domains when configured.
3. Included globs restrict other entities when configured.
4. With no include options, every non-excluded entity is eligible.

## Attributes

The default allowlist is:

```text
event_type,fan_mode,hvac_action,preset_mode,source_type
```

These attributes describe historical behavior and cannot be reconstructed from
the entity's current Home Assistant state. Current `device_class`,
`state_class`, and `unit_of_measurement` metadata is intentionally omitted;
readers that need units or classes should enrich records from Home Assistant
entity registry/configuration.

Automation and script `last_triggered` values are used by the sampler to detect
executions but are not persisted. The emitted row's `last_updated` timestamp is
the execution time, avoiding a duplicate timestamp in every execution record.

Every other attribute is dropped. Re-adding attributes may undo the storage
savings and should be tested by measuring actual extent growth.

## Sampling

Default sample interval: 60 seconds.

- Numeric and timestamp state values are sampled once per interval.
- Automations and scripts emit when `last_triggered` changes, while
  `last_updated` records the execution time in ADX.
- Other categorical entities emit on state transitions.
- Unknown/unavailable values are ignored.

## Queue behavior

- Buffer flush: every second.
- Ingest flush: every 15 seconds.
- Default batch: 200.
- Retry: 5 seconds, doubling to 300 seconds.
- Queue cap: 100,000 records.

At the cap, event acceptance pauses. Increase the limit only after checking disk
space and the reason ADX ingestion is failing.

Starting with 0.1.6, the live durable queue is under `.cache/compact_adx` in the
Home Assistant configuration directory. Do not clear that subdirectory while it
contains records awaiting acknowledgment. Home Assistant excludes this directory
from its archives. Its pre-backup hook instead saves a standalone SQLite snapshot
of committed pending records under `.storage/compact_adx`. On upgrade or restore,
Compact ADX uses that file to seed the live queue if one does not already exist.

Before downgrading to 0.1.5 or earlier, let Compact ADX deliver all pending records
and create a fresh Home Assistant backup. Older versions only know the queue
path under `.storage/compact_adx`.
