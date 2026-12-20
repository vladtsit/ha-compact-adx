# Changelog

## 0.2.2

- Refresh monitored keys on health reports, including same-size replacements.
  Preserve uncertain reason codes separately from confirmed issues.
- Record catalog issue IDs and clears when the set changes at a constant count.
- Add the optional `compact_adx_watch` label for additional availability channels.
- Verify initial restorations using Recorder before sending valid startup rows.
  A failed lookup retains the snapshot and adds an audit warning.

## 0.2.1

- Resolve monitored health keys on the first report. Exclude ignored rows from
  zero-issue reports and flag ambiguous mappings.
- Separate current journal entries from archived startup snapshots.
- Iterate Home Assistant device registry entries with the current API.

## 0.2.0

- Preserve availability transitions and compact health and journal changes.
- Add a durable cursor, bounded Recorder replay, shutdown flushing and
  duplicate checks for ambiguous deliveries.
- Add queue and recovery diagnostics and optional per-minute execution counts.
- Keep the existing ADX table, mapping, config entry and pending queue.

## 0.1.6

- Give Home Assistant backups a consistent SQLite snapshot of the pending ADX
  queue rather than archiving live WAL files. Collection and ingestion continue
  while the archive is being written.
- Import the previous queue on upgrade and recover its snapshot on restore.

## 0.1.5

- Add a UI reconfigure flow for Entra tenant, application, and client-secret
  rotation.
- Validate replacement credentials before saving and keep the existing ADX
  destination and durable queue unchanged.

## 0.1.4

- Stop persisting duplicate automation/script `last_triggered` timestamps.
- Continue using `last_triggered` in memory for execution detection and store
  the event time in `last_updated`.

## 0.1.3

- Omit repeated current metadata attributes (`device_class`, `state_class`,
  and `unit_of_measurement`) from new rows.
- Retain dynamic historical attributes such as execution timestamps, event
  types, HVAC modes, and source types.

## 0.1.2

- Restore compatibility with Home Assistant 2026.11 diagnostic entity
  descriptions.
- Tie worker tasks to config-entry shutdown and stop them if platform setup
  fails.

## 0.1.1

- Prevent diagnostic sensors from being exported back to ADX under generic
  Home Assistant-generated entity IDs.
- Add stable suggested diagnostic entity IDs and regression coverage.

## 0.1.0

- Initial compact sampler and entity filters
- Bounded in-memory buffer
- Durable SQLite queue
- Direct AAD and Kusto REST client
- Config and options flows
- Diagnostic entities and redacted diagnostics
- HACS metadata, CI, migration, security, and capacity documentation
