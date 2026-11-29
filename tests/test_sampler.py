from datetime import UTC, datetime

from custom_components.compact_adx.sampler import CompactSampler, SamplerConfig


def test_numeric_sensor_is_sampled_once_per_interval():
    sampler = CompactSampler(SamplerConfig(sample_interval=60))
    first = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    second = datetime(2026, 1, 1, 12, 0, 30, tzinfo=UTC)
    third = datetime(2026, 1, 1, 12, 1, 1, tzinfo=UTC)

    assert sampler.compact("sensor.power", "100", {}, first, "90")
    assert sampler.compact("sensor.power", "101", {}, second, "100") is None
    assert sampler.compact("sensor.power", "102", {}, third, "101")


def test_categorical_transition_and_attribute_allowlist():
    sampler = CompactSampler(
        SamplerConfig(
            attributes=frozenset({"state_class", "unit_of_measurement"})
        )
    )
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    row = sampler.compact(
        "binary_sensor.motion",
        "on",
        {
            "state_class": "measurement",
            "unit_of_measurement": None,
            "friendly_name": "remove",
            "context": {"id": "remove"},
        },
        now,
        "off",
    )

    assert row is not None
    assert row["attributes"] == {"state_class": "measurement"}
    assert row["context"] is None
    assert row["last_changed"] is None
    assert sampler.compact(
        "binary_sensor.motion", "on", {}, now, "on"
    ) is None


def test_automation_executes_when_last_triggered_changes():
    sampler = CompactSampler(SamplerConfig())
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    row = sampler.compact(
        "automation.pump",
        "on",
        {"last_triggered": "2026-01-01T12:00:00Z"},
        now,
        "on",
        {"last_triggered": "2026-01-01T11:00:00Z"},
    )
    assert row is not None
    assert row["attributes"] == {}


def test_excluded_entity_glob_and_unknown_state_are_dropped():
    sampler = CompactSampler(
        SamplerConfig(exclude_entity_globs=("sensor.compact_adx_*",))
    )
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    assert sampler.compact("sensor.compact_adx_test", "1", {}, now) is None
    assert sampler.compact("sensor.live", "unavailable", {}, now) is None


def test_diagnostic_entities_are_excluded_by_default():
    sampler = CompactSampler(SamplerConfig())
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    assert sampler.compact("sensor.queued_records", "2", {}, now) is None
    assert sampler.compact("sensor.records_sent", "10", {}, now) is None
    assert sampler.compact("sensor.queue_size", "1024", {}, now) is None
    assert (
        sampler.compact(
            "sensor.last_successful_ingestion",
            "2026-01-01T11:00:00Z",
            {"device_class": "timestamp"},
            now,
        )
        is None
    )


def test_password_input_text_is_never_exported():
    sampler = CompactSampler(SamplerConfig())
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    assert (
        sampler.compact(
            "input_text.api_key",
            "topsecret",
            {"mode": "password"},
            now,
            "",
        )
        is None
    )


def test_default_attributes_only_keep_historical_values():
    sampler = CompactSampler(SamplerConfig())
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    row = sampler.compact(
        "sensor.temperature",
        "20.1",
        {
            "device_class": "temperature",
            "state_class": "measurement",
            "unit_of_measurement": "°C",
            "source_type": "mqtt",
        },
        now,
    )
    assert row is not None
    assert row["attributes"] == {"source_type": "mqtt"}


def test_datetime_attribute_is_serialized_to_iso_string():
    sampler = CompactSampler(
        SamplerConfig(attributes=frozenset({"custom_datetime"}))
    )
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    row = sampler.compact(
        "automation.pump",
        "on",
        {
            "last_triggered": "2026-01-01T12:00:00Z",
            "custom_datetime": datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC),
        },
        now,
        "on",
        {
            "last_triggered": "2026-01-01T11:00:00Z",
            "custom_datetime": datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC),
        },
    )
    assert row is not None
    assert row["attributes"]["custom_datetime"] == "2026-01-01T11:00:00Z"
