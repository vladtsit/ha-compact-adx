# Migration

## From Home Assistant's stock Azure Data Explorer integration

1. Disable, but do not delete, the stock `azure_data_explorer` config entry.
2. Install Compact ADX and configure the same cluster, database, table, and
   mapping.
3. Use `sensors` and `ha_json_mapping`.
4. Start with a small include filter or run one monitored interval.
5. Verify that compact rows have null `context` and `last_changed`.
6. Enable normal filters.
7. Observe the queue and ADX capacity for 24 hours.
8. Leave the stock entry disabled. It sends complete State payloads and cannot
   select a compact representation.

## From the temporary Node-RED/VM collector

1. Keep the existing producer and collector running.
2. Install and configure Compact ADX.
3. Add the current Node-RED filter allowlist to Compact ADX options.
4. Enable Compact ADX while keeping the old Node-RED tab disabled.
5. Verify compact rows appear directly from the integration.
6. Observe for 24 hours.
7. Stop the VM collector only after its queue is empty.
8. Remove the Node-RED compact tab.
9. Keep the dedicated ONVIF pipeline independent.

## Existing history

Compact ADX writes to the existing `sensors` table. Old and new rows coexist,
so existing KQL and dashboards do not need a union function or table migration.

## Rollback

1. Disable the Compact ADX config entry.
2. Confirm its queue has committed.
3. Restore the previous stock integration or Node-RED producer.
4. Keep the SQLite database as evidence until the replacement path is verified.

Do not delete the Compact ADX queue database after an outage until every queued
row is either ingested or deliberately archived.
