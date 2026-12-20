# Compact ADX for Home Assistant

Compact ADX is a Home Assistant custom integration that sends compact state
records to an Azure Data Explorer (Kusto) table with a durable, low-memory queue.
It is designed as a replacement for the broad stock `azure_data_explorer`
integration when a free or capacity-limited cluster must preserve useful history.

## What it does

```text
Home Assistant state change
  -> compact sampling/filtering
  -> bounded in-memory batch
  -> persistent SQLite queue
  -> batched Kusto ingestion
  -> existing sensors table
```

The integration does not require Node-RED, MQTT, an add-on, a VM collector, or a
separate table. It uses the existing `sensors` schema and `ha_json_mapping`.

## ADX prerequisites

The target table must contain:

```text
entity_id:string
state:string
attributes:dynamic
last_changed:datetime
last_updated:datetime
context:dynamic
```

An Entra application needs only:

- **Database Viewer**
- **Database Ingestor**

The existing ingestion mapping should be named `ha_json_mapping`. Use a different
mapping name in options only if your table already has one.

## Install

### HACS

1. Open HACS in Home Assistant.
2. Add `https://github.com/vladtsit/ha-compact-adx` as a custom repository.
3. Select **Integration**.
4. Install and restart Home Assistant.

### Manual

Copy `custom_components/compact_adx` into the Home Assistant `/config/custom_components`
directory, then restart Home Assistant.

## Configure

Add **Compact ADX** under Settings → Devices & services.

Required values:

- Instance name
- Cluster query URI
- Database
- Table, default `sensors`
- Mapping, default `ha_json_mapping`
- Tenant ID
- Application/client ID
- Client secret
- Site label

The config flow validates Viewer access before creating an entry.

### Update credentials in Home Assistant

To rotate an expired client secret or change the Entra application:

1. Open **Settings → Devices & services**.
2. Select the **Compact ADX** integration.
3. Open the entry menu for the destination and choose **Reconfigure**.
4. Enter the Tenant ID, Application/client ID, and the complete replacement
   client secret.
5. Select **Submit**.

Compact ADX validates Viewer access before saving. The entry and queue are then
reloaded with the new credentials. The client secret is never pre-filled.
Cluster, database, table, and ingestion mapping stay unchanged, so a durable
queue is not redirected to a different destination.

## Default compaction

- Numeric values: one record per entity per 60 seconds.
- Timestamp-valued sensors: one record per 60 seconds.
- Categorical values: state transitions only.
- Execution timestamps are detected from `last_triggered`. You can group selected
  automation runs by UTC minute in the options.
- Availability transitions bypass normal sampling for watched entities.
- `context` and `last_changed`: omitted and stored as null.
- Attributes are allowlisted to historical behavior only. Current metadata such
  as units, state class, and device class is not repeated in every row; readers
  can enrich it from Home Assistant configuration. Values such as
  `friendly_name`, credentials, and raw camera/image payloads are not forwarded.

## Event history and restart recovery

Compact ADX records actual state transitions for binary sensors, alarm panels,
timers and control helpers. It also tracks entities and devices carrying
`power_*`, `monitor_*` or `security_*` labels listed in [recovery.py](custom_components/compact_adx/recovery.py).
Add the HA label `compact_adx_watch` directly to an entity or its device to
include additional channels without assigning alarm or power policies.
The "Record availability" option records changes to `unknown` or `unavailable`
and the first valid measurement after them. An initial observation is marked
with `attributes.initial`. With Recorder recovery enabled a valid initial row
also gets `availability: restored` if its preceding Recorder state was missing.
The timestamp marks the observation. The actual return during downtime is unknown.
A failed baseline query emits `baseline_failed` and leaves the snapshot intact.

For compatible `*_sensor_health` sensors the exporter stores issue IDs, severity,
reason and cleared IDs. The optional template named after the sensor object ID
can provide a JSON `registry()` mapping report codes to monitored entity keys.
The mapping refreshes on each report. When the count disagrees, inspect
`mapping_incomplete` and `candidates` before attributing an incident.
A security journal emits changed tags and status fields without message text.
`*_catalog_health` emits count transitions. For composition, supply an `issues` list
attribute on that sensor or a companion `sensor.*_catalog_issues` sensor.
Use stable lowercase codes such as `missing_device/12` or `invalid_role/sensor.a`.
Changes emit the sorted current list and cleared IDs even at a constant count.
Ordering alone is ignored. Use `last_updated` as event time.

The SQLite checkpoint advances in the same transaction as the queue insert.
At startup the integration listens to new events and replays important changes
from Recorder with five seconds of overlap. The replay limit defaults to 360
minutes. A new queue starts with three minutes of lookback. Zero disables replay.
Recovery depends on Recorder retention and cannot reconstruct events that HA
never observed. Replayed rows carry `attributes.replayed`. Ambiguous retries
and replay batches check existing rows by entity, UTC timestamp and state.
This reduces duplicates but cannot guarantee exactly-once delivery.

The comma-separated minute aggregation option is empty by default. A selected
automation still reports state changes. Execution totals appear as ADX-only
`sensor.compact_adx_runs_<object_id>` records with first and last trigger times.
Sum their numeric states to combine partial minutes after a reload. Abrupt
shutdown can lose the unfinished minute. Avoid aggregation for automations
where the exact time of every invocation matters.

## Diagnostics

The integration creates:

- queued records
- queue bytes
- records sent
- last successful ingestion

- last event and age of the oldest queued row
- skipped events, recovered records and avoided duplicates
- last Recorder scan and coverage warnings

Runtime counters reset on reload. ADX-only `sensor.compact_adx_audit` rows
mark startup, shutdown, scan outcomes, queue pauses and 15-minute heartbeats.
A successful scan reports source coverage only within Recorder's limits.
Diagnostics never include credentials or queued event payloads.

## Resource profile

Default limits:

- Maximum in-memory buffer: 2,000 records
- Maximum SQLite queue: 100,000 records
- Batch size: 200 records
- Flush interval: 15 seconds
- Initial retry delay: 5 seconds
- Maximum retry delay: 300 seconds

See [PERFORMANCE.md](docs/PERFORMANCE.md) for sizing.

## Migration

See [MIGRATION.md](docs/MIGRATION.md) for moving from the stock
`azure_data_explorer` integration or the temporary Node-RED/VM collector design.

## Security

See [SECURITY.md](SECURITY.md). Do not include credentials in issues, logs, or
diagnostics.

## Status

Initial public release. Validate for at least 24 hours on one site before
enabling it on additional Home Assistant instances.
