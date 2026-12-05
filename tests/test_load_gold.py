import sqlite3
from pathlib import Path

import pytest

from src.load_gold import load_gold_to_sqlite


def _write_gold_csv(
    csv_path: Path, obs_date: str, avg_delay_min: float, total_delayed_trips: int
) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    csv_path.write_text(
        "obs_date,joined_hours,valid_joined_hours,avg_temp_c,total_precip_mm,max_wind_kmh,avg_delay_min,avg_on_time_rate,total_delayed_trips,generated_at_utc\n"
        f"{obs_date},24,24,1.5,0.2,10.0,{avg_delay_min},0.85,{total_delayed_trips},2026-12-05T12:00:00+00:00\n",
        encoding="utf-8",
    )


def test_load_gold_to_sqlite_upserts_idempotently(tmp_path: Path):
    db_path = tmp_path / "reliability.db"
    csv_path = tmp_path / "daily_weather_transit_reliability.csv"

    _write_gold_csv(csv_path, "2026-12-05", avg_delay_min=3.0, total_delayed_trips=10)
    assert load_gold_to_sqlite(csv_path, db_path) == 1

    # Re-run same date with updated metrics -> row count stays 1 and values update
    _write_gold_csv(csv_path, "2026-12-05", avg_delay_min=5.5, total_delayed_trips=18)
    assert load_gold_to_sqlite(csv_path, db_path) == 1

    with sqlite3.connect(db_path) as conn:
        rows = conn.execute(
            "SELECT obs_date, avg_delay_min, total_delayed_trips FROM daily_weather_transit_reliability"
        ).fetchall()

    assert len(rows) == 1
    assert rows[0] == ("2026-12-05", 5.5, 18)


def test_load_gold_to_sqlite_missing_file_raises(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        load_gold_to_sqlite(tmp_path / "missing.csv", tmp_path / "reliability.db")


def test_load_gold_to_sqlite_empty_csv_raises(tmp_path: Path):
    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text(
        "obs_date,joined_hours,valid_joined_hours,avg_temp_c,total_precip_mm,max_wind_kmh,avg_delay_min,avg_on_time_rate,total_delayed_trips,generated_at_utc\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="empty"):
        load_gold_to_sqlite(empty_csv, tmp_path / "reliability.db")
