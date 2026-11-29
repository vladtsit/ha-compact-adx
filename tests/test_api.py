import pytest

from custom_components.compact_adx.api import (
    CompactAdxClient,
    CompactAdxIngestError,
)


class FakeSession:
    pass


def test_cluster_ingest_prefix_is_removed():
    client = CompactAdxClient(
        FakeSession(),
        "https://ingest-example.region.kusto.windows.net/",
        "db",
        "sensors",
        "ha_json_mapping",
        "tenant",
        "client",
        "secret",
    )
    assert client.cluster_uri == "https://example.region.kusto.windows.net"


def test_table_name_is_escaped_for_kusto():
    client = CompactAdxClient(
        FakeSession(),
        "https://example.region.kusto.windows.net",
        "db",
        "sensor's",
        "ha_json_mapping",
        "tenant",
        "client",
        "secret",
    )
    assert client._quoted_table() == "['sensor''s']"


def test_ingest_command_uses_existing_mapping_and_multijson():
    client = CompactAdxClient(
        FakeSession(),
        "https://example.region.kusto.windows.net",
        "db",
        "sensors",
        "ha_json_mapping",
        "tenant",
        "client",
        "secret",
    )
    command = client.build_ingest_command(
        [
            {
                "entity_id": "sensor.power",
                "state": "1",
                "attributes": {},
                "last_changed": None,
                "last_updated": "2026-01-01T00:00:00Z",
                "context": None,
            }
        ]
    )
    assert ".ingest inline into table ['sensors']" in command
    assert 'format="multijson"' in command
    assert 'ingestionMappingReference="ha_json_mapping"' in command
    assert '"context":null' in command


def test_kusto_query_status_failure_raises():
    client = CompactAdxClient(
        FakeSession(),
        "https://example.region.kusto.windows.net",
        "db",
        "sensors",
        "ha_json_mapping",
        "tenant",
        "client",
        "secret",
    )
    response = {
        "Tables": [
            {
                "Columns": [
                    {"ColumnName": "Severity"},
                    {"ColumnName": "StatusCode"},
                    {"ColumnName": "StatusDescription"},
                ],
                "Rows": [[2, 400, "Ingestion failed"]],
            }
        ]
    }
    with pytest.raises(CompactAdxIngestError, match="Ingestion failed"):
        client._raise_kusto_response(response)


def test_ingestion_requires_acknowledgment():
    client = CompactAdxClient(
        FakeSession(),
        "https://example.region.kusto.windows.net",
        "db",
        "sensors",
        "ha_json_mapping",
        "tenant",
        "client",
        "secret",
    )
    with pytest.raises(
        CompactAdxIngestError, match="ingestion acknowledgment"
    ):
        client._raise_kusto_response(
            {"Tables": []}, require_ingestion_result=True
        )


def test_kusto_successful_ingestion_result_is_acknowledged():
    client = CompactAdxClient(
        FakeSession(),
        "https://example.region.kusto.windows.net",
        "db",
        "sensors",
        "ha_json_mapping",
        "tenant",
        "client",
        "secret",
    )
    response = {
        "Tables": [
            {
                "Columns": [
                    {"ColumnName": "ExtentId"},
                    {"ColumnName": "RowCount"},
                ],
                "Rows": [["extent-id", 1]],
            }
        ]
    }
    client._raise_kusto_response(response, require_ingestion_result=True)
