# Performance and capacity

## Memory

The integration keeps:

- one sampling timestamp per entity;
- at most `max_buffer_records` compact rows before SQLite flush;
- one ADX batch, bounded by `batch_size`.

Default estimated upper bound for application-owned event memory is a few
megabytes at 2,000 buffered rows. Actual allocator behavior depends on the
Home Assistant runtime and payload contents.

## CPU and I/O

- One lightweight state listener.
- One second buffer loop, normally no-op between flushes.
- One ingestion worker.
- SQLite writes are serialized and run in Home Assistant's executor.
- Kusto network work uses Home Assistant's shared `aiohttp` session.
- Routine entity-state sampling uses no disk or network call per event.

## Queue

The durable queue is:

```text
/config/.storage/compact_adx/<entry_id>.sqlite3
```

It uses WAL mode and synchronous=NORMAL. Queue rows are committed only after
ADX acknowledges the batch. `max_queue_records` is a hard configured ceiling;
when reached, Compact ADX stops accepting events and reports the condition
instead of silently replacing queued records.

## Estimate future growth

Approximate logical row size:

```text
daily rows × average compact-row bytes
```

For a measured Spain sample:

- ~149 compact rows/minute
- ~214,000 rows/day
- roughly 64 logical bytes/row with dynamic attributes only
- roughly 13 MiB logical/day before ADX compression

Always measure actual extent growth on the target cluster; compression varies
substantially by entity IDs, values, attributes, and extent age.

Static entity metadata is omitted by default. The default dynamic allowlist
only retains historical behavior such as mode changes and source/event type.
`last_triggered` is evaluated in memory to detect automation/script execution,
but `last_updated` carries the event time so the duplicate timestamp is not
persisted. On a recent Spain sample, omitting `device_class`,
`state_class`, and `unit_of_measurement` reduced serialized attribute data from
about 56.7 to 4.7 bytes per row; actual compressed savings must be measured.

Keep a multi-GiB operational margin on Azure Data Explorer free clusters. The
displayed remaining storage and admission limit can differ because of service
reserve and asynchronous garbage collection.
