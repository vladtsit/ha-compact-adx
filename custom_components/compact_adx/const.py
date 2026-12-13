"""Constants for Compact ADX."""

from __future__ import annotations

from typing import Final

DOMAIN: Final = "compact_adx"

CONF_CLUSTER_URI = "cluster_uri"
CONF_DATABASE = "database"
CONF_TABLE = "table"
CONF_MAPPING = "mapping"
CONF_TENANT_ID = "tenant_id"
CONF_CLIENT_ID = "client_id"
CONF_CLIENT_SECRET = "client_secret"
CONF_SITE = "site"

CONF_SAMPLE_INTERVAL = "sample_interval"
CONF_FLUSH_INTERVAL = "flush_interval"
CONF_BATCH_SIZE = "batch_size"
CONF_MAX_QUEUE_RECORDS = "max_queue_records"
CONF_MAX_BUFFER_RECORDS = "max_buffer_records"
CONF_RETRY_INITIAL = "retry_initial"
CONF_RETRY_MAX = "retry_max"
CONF_INCLUDE_DOMAINS = "include_domains"
CONF_EXCLUDE_DOMAINS = "exclude_domains"
CONF_INCLUDE_ENTITY_GLOBS = "include_entity_globs"
CONF_EXCLUDE_ENTITY_GLOBS = "exclude_entity_globs"
CONF_EXCLUDE_ENTITIES = "exclude_entities"
CONF_ATTRIBUTES = "attributes"

DEFAULT_TABLE = "sensors"
DEFAULT_MAPPING = "ha_json_mapping"
DEFAULT_SAMPLE_INTERVAL = 60
DEFAULT_FLUSH_INTERVAL = 15
DEFAULT_BATCH_SIZE = 200
DEFAULT_MAX_QUEUE_RECORDS = 100_000
DEFAULT_MAX_BUFFER_RECORDS = 2_000
DEFAULT_RETRY_INITIAL = 5
DEFAULT_RETRY_MAX = 300

DEFAULT_ATTRIBUTES = (
    "event_type",
    "fan_mode",
    "hvac_action",
    "preset_mode",
    "source_type",
)

DEFAULT_SAMPLED_DOMAINS = frozenset(
    {
        "camera",
        "climate",
        "image",
        "input_number",
        "input_text",
        "number",
        "sun",
        "weather",
    }
)

DEFAULT_EXCLUDE_ENTITY_GLOBS = (
    "sensor.compact_adx_*",
    "event.dahua*_object_detected",
)

DEFAULT_EXCLUDE_ENTITIES = (
    "sensor.queued_records",
    "sensor.records_sent",
    "sensor.queue_size",
    "sensor.last_successful_ingestion",
)

STATE_UNKNOWN = "unknown"
STATE_UNAVAILABLE = "unavailable"

TOKEN_SAFETY_MARGIN_SECONDS = 60
HTTP_TIMEOUT_SECONDS = 30

CONF_AVAILABILITY = "record_availability"
CONF_RECOVERY = "recovery_minutes"
CONF_ROLLUPS = "minute_automations"
DEFAULT_RECOVERY = 360
