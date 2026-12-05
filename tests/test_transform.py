from src.transform import build_gold_daily_summary, normalize_hourly_records


def test_normalize_deduplicates_and_flags_bad_rows():
    envelope = {
        "payload": {
            "hourly": {
                "time": [
                    "2026-12-05T00:00:00Z",
                    "2026-12-05T00:00:00Z",  # duplicate timestamp
                    "2026-12-05T01:00:00Z",  # negative precipitation (invalid)
                    "2026-12-05T02:00:00Z",  # non-numeric wind (invalid)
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
