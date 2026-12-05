import argparse
import sqlite3
from pathlib import Path

import pandas as pd

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS daily_weather_transit_reliability (
    obs_date TEXT PRIMARY KEY,
    joined_hours INTEGER,
    valid_joined_hours INTEGER,
    avg_temp_c REAL,
    total_precip_mm REAL,
    max_wind_kmh REAL,
    avg_delay_min REAL,
    avg_on_time_rate REAL,
    total_delayed_trips INTEGER,
    generated_at_utc TEXT
);
"""

UPSERT_SQL = """
INSERT INTO daily_weather_transit_reliability (
    obs_date,
    joined_hours,
    valid_joined_hours,
    avg_temp_c,
    total_precip_mm,
    max_wind_kmh,
    avg_delay_min,
    avg_on_time_rate,
    total_delayed_trips,
    generated_at_utc
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(obs_date) DO UPDATE SET
    joined_hours = excluded.joined_hours,
    valid_joined_hours = excluded.valid_joined_hours,
    avg_temp_c = excluded.avg_temp_c,
    total_precip_mm = excluded.total_precip_mm,
    max_wind_kmh = excluded.max_wind_kmh,
    avg_delay_min = excluded.avg_delay_min,
    avg_on_time_rate = excluded.avg_on_time_rate,
    total_delayed_trips = excluded.total_delayed_trips,
    generated_at_utc = excluded.generated_at_utc;
"""


def load_gold_to_sqlite(gold_csv: Path, db_path: Path) -> int:
    if not gold_csv.exists():
        raise FileNotFoundError(f"Gold CSV not found: {gold_csv}")

    df = pd.read_csv(gold_csv)
    if df.empty:
        raise ValueError(f"Gold CSV is empty: {gold_csv}")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        (
            str(r["obs_date"]),
            int(r["joined_hours"]),
            int(r["valid_joined_hours"]),
            None if pd.isna(r["avg_temp_c"]) else float(r["avg_temp_c"]),
            None if pd.isna(r["total_precip_mm"]) else float(r["total_precip_mm"]),
            None if pd.isna(r["max_wind_kmh"]) else float(r["max_wind_kmh"]),
            None if pd.isna(r["avg_delay_min"]) else float(r["avg_delay_min"]),
            None if pd.isna(r["avg_on_time_rate"]) else float(r["avg_on_time_rate"]),
            int(r["total_delayed_trips"]),
            str(r["generated_at_utc"]),
        )
        for _, r in df.iterrows()
    ]

    with sqlite3.connect(db_path) as conn:
        conn.execute(CREATE_TABLE_SQL)
        conn.executemany(UPSERT_SQL, rows)
        conn.commit()

    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Load Gold reliability CSV into SQLite"
    )
    parser.add_argument(
        "--date", type=str, required=True, help="Partition date YYYY-MM-DD"
    )
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--db-path", type=Path, default=None)
    args = parser.parse_args()

    gold_csv = (
        args.data_dir
        / "gold"
        / f"ingest_date={args.date}"
        / "daily_weather_transit_reliability.csv"
    )
    db_path = args.db_path or (args.data_dir / "gold" / "reliability.db")
    count = load_gold_to_sqlite(gold_csv=gold_csv, db_path=db_path)
    print(f"Upserted {count} row(s) from {gold_csv} into {db_path}")


if __name__ == "__main__":
    main()
