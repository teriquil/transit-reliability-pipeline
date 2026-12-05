from pathlib import Path

import pytest

from src.transform import (
    build_gold_daily_summary,
    build_joined_reliability_tables,
    normalize_hourly_records,
    normalize_transit_records,
    run_transform,
)


def test_normalize_deduplicates_and_flags_bad_rows():
    envelope = {
        "payload": {
            "hourly": {
                "time": [
                    "2026-12-05T00:00:00Z",
                    "2026-12-05T00:00:00Z",
                    "2026-12-05T01:00:00Z",
                    "2026-12-05T02:00:00Z",
                ],
                "temperature_2m": [2.0, 4.0, 3.0, 5.0],
                "precipitation": [0.0, 1.5, -2.0, 0.5],
                "wind_speed_10m": [10.0, 12.0, 8.0, "bad_value"],
            }
        }
    }

    silver = normalize_hourly_records(envelope)

    assert len(silver) == 3

    first_row = silver.iloc[0]
    assert first_row["temp_c"] == 4.0
    assert first_row["precip_mm"] == 1.5
    assert bool(first_row["quality_ok"]) is True

    bad_precip_row = silver.iloc[1]
    assert bool(bad_precip_row["quality_ok"]) is False

    bad_wind_row = silver.iloc[2]
    assert bool(bad_wind_row["quality_ok"]) is False


def test_build_gold_daily_summary_computes_valid_metrics():
    envelope = {
        "payload": {
            "hourly": {
                "time": ["2026-12-05T00:00:00Z", "2026-12-05T01:00:00Z"],
                "temperature_2m": [2.0, 6.0],
                "precipitation": [1.0, 2.5],
                "wind_speed_10m": [14.0, 22.0],
            }
        }
    }

    silver = normalize_hourly_records(envelope)
    gold = build_gold_daily_summary(silver)

    assert len(gold) == 1
    row = gold.iloc[0]
    assert row["obs_date"] == "2026-12-05"
    assert row["total_rows"] == 2
    assert row["valid_rows"] == 2
    assert row["avg_temp_c"] == 4.0
    assert row["max_wind_kmh"] == 22.0
    assert row["total_precip_mm"] == 3.5


def test_empty_hourly_payload_returns_empty_silver_and_gold():
    silver = normalize_hourly_records({"payload": {"hourly": {}}})
    gold = build_gold_daily_summary(silver)

    assert silver.empty
    assert list(silver.columns) == [
        "observed_at_utc",
        "obs_date",
        "temp_c",
        "precip_mm",
        "wind_kmh",
        "quality_ok",
    ]
    assert gold.empty
    assert list(gold.columns) == [
        "obs_date",
        "total_rows",
        "valid_rows",
        "avg_temp_c",
        "max_wind_kmh",
        "total_precip_mm",
        "generated_at_utc",
    ]


def test_weather_and_transit_join_into_daily_reliability():
    weather_envelope = {
        "payload": {
            "hourly": {
                "time": ["2026-12-05T07:00:00Z", "2026-12-05T08:00:00Z"],
                "temperature_2m": [1.0, 3.0],
                "precipitation": [0.5, 1.5],
                "wind_speed_10m": [12.0, 18.0],
            }
        }
    }
    transit_envelope = {
        "payload": {
            "records": [
                {
                    "timestamp_utc": "2026-12-05T07:00:00Z",
                    "route_id": "LINE_1",
                    "scheduled_trips": 10,
                    "delayed_trips": 2,
                    "avg_delay_min": 4.0,
                },
                {
                    "timestamp_utc": "2026-12-05T08:00:00Z",
                    "route_id": "LINE_1",
                    "scheduled_trips": 10,
                    "delayed_trips": 4,
                    "avg_delay_min": 8.0,
                },
            ]
        }
    }

    weather_silver = normalize_hourly_records(weather_envelope)
    transit_silver = normalize_transit_records(transit_envelope)
    joined_hourly, gold = build_joined_reliability_tables(
        weather_silver, transit_silver
    )

    assert len(joined_hourly) == 2
    assert len(gold) == 1
    row = gold.iloc[0]
    assert row["obs_date"] == "2026-12-05"
    assert row["joined_hours"] == 2
    assert row["valid_joined_hours"] == 2
    assert row["avg_temp_c"] == 2.0
    assert row["total_precip_mm"] == 2.0
    assert row["max_wind_kmh"] == 18.0
    assert row["avg_delay_min"] == 6.0
    assert row["total_delayed_trips"] == 6


def test_run_transform_fails_when_zero_valid_rows(tmp_path: Path):
    bronze_dir = tmp_path / "bronze" / "weather" / "ingest_date=2026-12-05"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    (bronze_dir / "raw_weather.json").write_text(
        '{"payload": {"hourly": {"time": ["2026-12-05T00:00:00Z"], "temperature_2m": [-150.0], "precipitation": [0.0], "wind_speed_10m": [5.0]}}}',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="zero valid weather rows"):
        run_transform(data_root=tmp_path, ingest_date="2026-12-05")


def test_normalize_transit_records_handles_invalid_counts_and_duplicates():
    envelope = {
        "payload": {
            "records": [
                {
                    "timestamp_utc": "2026-12-05T07:00:00Z",
                    "route_id": "LINE_1",
                    "scheduled_trips": 10,
                    "delayed_trips": 2,
                    "avg_delay_min": 4.0,
                },
                {
                    "timestamp_utc": "2026-12-05T07:00:00Z",
                    "route_id": "LINE_1",
                    "scheduled_trips": 10,
                    "delayed_trips": 3,
                    "avg_delay_min": 6.0,
                },
                {
                    "timestamp_utc": "2026-12-05T08:00:00Z",
                    "route_id": "LINE_1",
                    "scheduled_trips": 10,
                    "delayed_trips": 12,
                    "avg_delay_min": 5.0,
                },
                {
                    "timestamp_utc": "2026-12-05T09:00:00Z",
                    "route_id": "LINE_1",
                    "scheduled_trips": 0,
                    "delayed_trips": 0,
                    "avg_delay_min": 1.0,
                },
                {
                    "timestamp_utc": "2026-12-05T10:00:00Z",
                    "route_id": "LINE_1",
                    "scheduled_trips": 8,
                    "delayed_trips": 1,
                    "avg_delay_min": 500.0,
                },
            ]
        }
    }

    silver = normalize_transit_records(envelope)

    assert len(silver) == 4
    row_07 = silver[silver["hour_utc"] == 7].iloc[0]
    assert bool(row_07["quality_ok"]) is True
    assert row_07["delayed_trips"] == 3.0
    assert row_07["avg_delay_min"] == 6.0
    assert row_07["on_time_rate"] == 0.7

    for hr in (8, 9, 10):
        row = silver[silver["hour_utc"] == hr].iloc[0]
        assert bool(row["quality_ok"]) is False
