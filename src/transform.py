import argparse
import json
from datetime import UTC, datetime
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

    silver = silver.dropna(subset=["observed_at_utc"]).sort_values("observed_at_utc")
    silver = silver.drop_duplicates(
        subset=["observed_at_utc"], keep="last"
    ).reset_index(drop=True)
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

    valid_df = silver_df[silver_df["quality_ok"] == True].copy()
    generated_at = datetime.now(UTC).isoformat()

    rows = []
    for obs_date, group in silver_df.groupby("obs_date", sort=True):
        valid_group = valid_df[valid_df["obs_date"] == obs_date]
        rows.append(
            {
                "obs_date": obs_date,
                "total_rows": len(group),
                "valid_rows": len(valid_group),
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


def normalize_transit_records(raw_envelope: dict) -> pd.DataFrame:
    records = raw_envelope.get("payload", {}).get("records", [])
    columns = [
        "observed_at_utc",
        "obs_date",
        "hour_utc",
        "route_id",
        "scheduled_trips",
        "delayed_trips",
        "avg_delay_min",
        "on_time_rate",
        "quality_ok",
    ]
    if not records:
        return pd.DataFrame(columns=columns)

    df = pd.DataFrame(records)
    parsed_ts = pd.to_datetime(df.get("timestamp_utc"), utc=True, errors="coerce")
    scheduled = pd.to_numeric(df.get("scheduled_trips"), errors="coerce")
    delayed = pd.to_numeric(df.get("delayed_trips"), errors="coerce")
    delay_min = pd.to_numeric(df.get("avg_delay_min"), errors="coerce")
    route_series = (
        df.get("route_id", pd.Series(["UNKNOWN"] * len(df)))
        .fillna("UNKNOWN")
        .astype(str)
    )

    valid_mask = (
        parsed_ts.notna()
        & scheduled.notna()
        & delayed.notna()
        & delay_min.notna()
        & (scheduled > 0)
        & (delayed >= 0)
        & (delayed <= scheduled)
        & (delay_min >= 0)
        & (delay_min <= 300)
    )

    on_time_rate = ((scheduled - delayed) / scheduled).where(valid_mask)

    silver = pd.DataFrame(
        {
            "observed_at_utc": parsed_ts,
            "obs_date": parsed_ts.dt.strftime("%Y-%m-%d"),
            "hour_utc": parsed_ts.dt.hour,
            "route_id": route_series,
            "scheduled_trips": scheduled.where(valid_mask),
            "delayed_trips": delayed.where(valid_mask),
            "avg_delay_min": delay_min.where(valid_mask),
            "on_time_rate": on_time_rate.round(4),
            "quality_ok": valid_mask,
        }
    )

    silver = silver.dropna(subset=["observed_at_utc"]).sort_values("observed_at_utc")
    silver = silver.drop_duplicates(
        subset=["observed_at_utc", "route_id"], keep="last"
    ).reset_index(drop=True)
    return silver


def build_joined_reliability_tables(
    weather_silver: pd.DataFrame,
    transit_silver: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    gold_cols = [
        "obs_date",
        "joined_hours",
        "valid_joined_hours",
        "avg_temp_c",
        "total_precip_mm",
        "max_wind_kmh",
        "avg_delay_min",
        "avg_on_time_rate",
        "total_delayed_trips",
        "generated_at_utc",
    ]
    if weather_silver.empty or transit_silver.empty:
        return pd.DataFrame(), pd.DataFrame(columns=gold_cols)

    w = weather_silver.copy()
    t = transit_silver.copy()

    w["hour_utc"] = pd.to_datetime(w["observed_at_utc"], utc=True).dt.hour
    t["hour_utc"] = pd.to_datetime(t["observed_at_utc"], utc=True).dt.hour

    joined_hourly = pd.merge(
        w,
        t,
        on=["obs_date", "hour_utc"],
        how="inner",
        suffixes=("_weather", "_transit"),
    )

    if joined_hourly.empty:
        return joined_hourly, pd.DataFrame(columns=gold_cols)

    valid_mask = (joined_hourly["quality_ok_weather"] == True) & (
        joined_hourly["quality_ok_transit"] == True
    )
    valid_joined = joined_hourly[valid_mask].copy()

    generated_at = datetime.now(UTC).isoformat()
    gold_rows = []
    for obs_date, group in joined_hourly.groupby("obs_date", sort=True):
        valid_group = valid_joined[valid_joined["obs_date"] == obs_date]
        gold_rows.append(
            {
                "obs_date": obs_date,
                "joined_hours": len(group),
                "valid_joined_hours": len(valid_group),
                "avg_temp_c": (
                    round(float(valid_group["temp_c"].mean()), 2)
                    if not valid_group.empty
                    else None
                ),
                "total_precip_mm": (
                    round(float(valid_group["precip_mm"].sum()), 2)
                    if not valid_group.empty
                    else None
                ),
                "max_wind_kmh": (
                    round(float(valid_group["wind_kmh"].max()), 2)
                    if not valid_group.empty
                    else None
                ),
                "avg_delay_min": (
                    round(float(valid_group["avg_delay_min"].mean()), 2)
                    if not valid_group.empty
                    else None
                ),
                "avg_on_time_rate": (
                    round(float(valid_group["on_time_rate"].mean()), 4)
                    if not valid_group.empty
                    else None
                ),
                "total_delayed_trips": (
                    int(valid_group["delayed_trips"].sum())
                    if not valid_group.empty
                    else 0
                ),
                "generated_at_utc": generated_at,
            }
        )

    return joined_hourly, pd.DataFrame(gold_rows)


def _resolve_weather_bronze_path(data_root: Path, ingest_date: str) -> Path:
    partitioned = (
        data_root
        / "bronze"
        / "weather"
        / f"ingest_date={ingest_date}"
        / "raw_weather.json"
    )
    legacy = data_root / "bronze" / f"ingest_date={ingest_date}" / "raw_weather.json"
    if partitioned.exists():
        return partitioned
    if legacy.exists():
        return legacy
    raise FileNotFoundError(f"Weather Bronze file not found: {partitioned}")


def run_transform(data_root: Path, ingest_date: str) -> tuple[Path, Path]:
    weather_bronze_file = _resolve_weather_bronze_path(
        data_root=data_root, ingest_date=ingest_date
    )
    raw_weather = json.loads(weather_bronze_file.read_text(encoding="utf-8"))
    silver_df = normalize_hourly_records(raw_weather)
    gold_df = build_gold_daily_summary(silver_df)

    if gold_df.empty or int(gold_df["valid_rows"].sum()) == 0:
        raise ValueError(
            f"Data quality check failed for {ingest_date}: zero valid weather rows in Gold output"
        )

    silver_dir = data_root / "silver" / f"ingest_date={ingest_date}"
    gold_dir = data_root / "gold" / f"ingest_date={ingest_date}"
    silver_dir.mkdir(parents=True, exist_ok=True)
    gold_dir.mkdir(parents=True, exist_ok=True)

    silver_path = silver_dir / "weather_hourly.csv"
    gold_path = gold_dir / "weather_daily_summary.csv"

    silver_df.to_csv(silver_path, index=False)
    gold_df.to_csv(gold_path, index=False)

    transit_bronze_file = (
        data_root
        / "bronze"
        / "transit"
        / f"ingest_date={ingest_date}"
        / "raw_transit.json"
    )
    if transit_bronze_file.exists():
        raw_transit = json.loads(transit_bronze_file.read_text(encoding="utf-8"))
        transit_silver_df = normalize_transit_records(raw_transit)
        transit_silver_path = silver_dir / "transit_hourly.csv"
        transit_silver_df.to_csv(transit_silver_path, index=False)

        joined_hourly_df, reliability_gold_df = build_joined_reliability_tables(
            silver_df, transit_silver_df
        )
        if (
            reliability_gold_df.empty
            or int(reliability_gold_df["valid_joined_hours"].sum()) == 0
        ):
            raise ValueError(
                f"Data quality check failed for {ingest_date}: zero valid joined weather-transit rows"
            )

        joined_silver_path = silver_dir / "weather_transit_hourly.csv"
        reliability_gold_path = gold_dir / "daily_weather_transit_reliability.csv"
        joined_hourly_df.to_csv(joined_silver_path, index=False)
        reliability_gold_df.to_csv(reliability_gold_path, index=False)

    return silver_path, gold_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Transform Bronze snapshots to Silver & Gold"
    )
    parser.add_argument(
        "--date", type=str, required=True, help="Partition date YYYY-MM-DD"
    )
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    silver_path, gold_path = run_transform(
        data_root=args.data_dir, ingest_date=args.date
    )
    print(f"Wrote Silver to {silver_path} and Gold to {gold_path}")


if __name__ == "__main__":
    main()
