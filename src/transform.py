import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd


def normalize_hourly_records(raw_envelope: dict) -> pd.DataFrame:
    hourly = raw_envelope.get("payload", {}).get("hourly", {})
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    precip = hourly.get("precipitation", [])
    winds = hourly.get("wind_speed_10m", [])

    if not times:
        return pd.DataFrame(
            columns=[
                "observed_at_utc",
                "obs_date",
                "temp_c",
                "precip_mm",
                "wind_kmh",
                "quality_ok",
            ]
        )

    max_len = max(len(times), len(temps), len(precip), len(winds))

    def pad(seq: list, length: int) -> list:
        return list(seq) + [None] * (length - len(seq))

    df = pd.DataFrame(
        {
            "raw_time": pad(times, max_len),
            "raw_temp_c": pad(temps, max_len),
            "raw_precip_mm": pad(precip, max_len),
            "raw_wind_kmh": pad(winds, max_len),
        }
    )

    parsed_ts = pd.to_datetime(df["raw_time"], utc=True, errors="coerce")
    temp_num = pd.to_numeric(df["raw_temp_c"], errors="coerce")
    precip_num = pd.to_numeric(df["raw_precip_mm"], errors="coerce")
    wind_num = pd.to_numeric(df["raw_wind_kmh"], errors="coerce")

    valid_mask = (
        parsed_ts.notna()
        & temp_num.notna()
        & precip_num.notna()
        & wind_num.notna()
        & temp_num.between(-80.0, 60.0)
        & (precip_num >= 0.0)
        & (wind_num >= 0.0)
    )

    silver = pd.DataFrame(
        {
            "observed_at_utc": parsed_ts,
            "obs_date": parsed_ts.dt.strftime("%Y-%m-%d"),
            "temp_c": temp_num.where(valid_mask),
            "precip_mm": precip_num.where(valid_mask),
            "wind_kmh": wind_num.where(valid_mask),
            "quality_ok": valid_mask,
        }
    )

    # Keep the latest record per timestamp for idempotent reruns
    silver = silver.dropna(subset=["observed_at_utc"]).sort_values("observed_at_utc")
    silver = silver.drop_duplicates(subset=["observed_at_utc"], keep="last").reset_index(
        drop=True
    )
    return silver


def build_gold_daily_summary(silver_df: pd.DataFrame) -> pd.DataFrame:
    if silver_df.empty:
        return pd.DataFrame(
            columns=[
                "obs_date",
                "total_rows",
                "valid_rows",
                "avg_temp_c",
                "max_wind_kmh",
                "total_precip_mm",
                "generated_at_utc",
            ]
        )

    valid_df = silver_df[silver_df["quality_ok"] == True].copy()  # noqa: E712
    generated_at = datetime.now(timezone.utc).isoformat()

    rows = []
    for obs_date, group in silver_df.groupby("obs_date", sort=True):
        valid_group = valid_df[valid_df["obs_date"] == obs_date]
        rows.append(
            {
                "obs_date": obs_date,
                "total_rows": int(len(group)),
                "valid_rows": int(len(valid_group)),
                "avg_temp_c": (
                    round(float(valid_group["temp_c"].mean()), 2)
                    if not valid_group.empty
                    else None
                ),
                "max_wind_kmh": (
                    round(float(valid_group["wind_kmh"].max()), 2)
                    if not valid_group.empty
                    else None
                ),
                "total_precip_mm": (
                    round(float(valid_group["precip_mm"].sum()), 2)
                    if not valid_group.empty
                    else None
                ),
                "generated_at_utc": generated_at,
            }
        )

    return pd.DataFrame(rows)


def run_transform(data_root: Path, ingest_date: str) -> tuple[Path, Path]:
    bronze_file = data_root / "bronze" / f"ingest_date={ingest_date}" / "raw_weather.json"
    if not bronze_file.exists():
        raise FileNotFoundError(f"Bronze file not found: {bronze_file}")

    raw_envelope = json.loads(bronze_file.read_text(encoding="utf-8"))
    silver_df = normalize_hourly_records(raw_envelope)
    gold_df = build_gold_daily_summary(silver_df)

    silver_dir = data_root / "silver" / f"ingest_date={ingest_date}"
    gold_dir = data_root / "gold" / f"ingest_date={ingest_date}"
    silver_dir.mkdir(parents=True, exist_ok=True)
    gold_dir.mkdir(parents=True, exist_ok=True)

    silver_path = silver_dir / "weather_hourly.csv"
    gold_path = gold_dir / "weather_daily_summary.csv"

    silver_df.to_csv(silver_path, index=False)
    gold_df.to_csv(gold_path, index=False)
    return silver_path, gold_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Transform Bronze snapshot to Silver & Gold")
    parser.add_argument("--date", type=str, required=True, help="Partition date YYYY-MM-DD")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    silver_path, gold_path = run_transform(data_root=args.data_dir, ingest_date=args.date)
    print(f"Wrote Silver to {silver_path} and Gold to {gold_path}")


if __name__ == "__main__":
    main()