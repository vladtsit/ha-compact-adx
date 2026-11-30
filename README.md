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
- Automations/scripts: only when `last_triggered` changes; execution time is
  stored in `last_updated`, not duplicated in `attributes`.
- `unknown` and `unavailable`: ignored.
- `context` and `last_changed`: omitted and stored as null.
- Attributes are allowlisted to historical behavior only. Current metadata such
  as units, state class, and device class is not repeated in every row; readers
  can enrich it from Home Assistant configuration. Values such as
  `friendly_name`, credentials, and raw camera/image payloads are not forwarded.

## Diagnostics

The integration creates:

- queued records
- queue bytes
- records sent
- last successful ingestion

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
