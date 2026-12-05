import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
import requests


OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_weather_payload(
    latitude: float,
    longitude: float,
    timezone_name: str = "UTC",
    timeout_sec: int = 15,
) -> dict:
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": "temperature_2m,precipitation,wind_speed_10m",
        "timezone": timezone_name,
    }
    response = requests.get(OPEN_METEO_URL, params=params, timeout=timeout_sec)
    response.raise_for_status()
    payload = response.json()
    if "hourly" not in payload or not isinstance(payload["hourly"], dict):
        raise ValueError("Unexpected API payload: missing 'hourly' object")
    return payload


def save_bronze_snapshot(
    payload: dict,
    output_root: Path,
    ingest_date: str,
) -> Path:
    fetched_at = datetime.now(timezone.utc).isoformat()
    envelope = {
        "ingested_at_utc": fetched_at,
        "ingest_date": ingest_date,
        "source": "open-meteo",
        "payload": payload,
    }
    target_dir = output_root / "bronze" / "weather" / f"ingest_date={ingest_date}"
    target_dir.mkdir(parents=True, exist_ok=True)
    target_file = target_dir / "raw_weather.json"
    target_file.write_text(json.dumps(envelope, indent=2), encoding="utf-8")
    return target_file


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract raw Open-Meteo data to Bronze")
    parser.add_argument("--lat", type=float, default=52.4064, help="Latitude")
    parser.add_argument("--lon", type=float, default=16.9252, help="Longitude")
    parser.add_argument(
        "--date",
        type=str,
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Partition date in YYYY-MM-DD format",
    )
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    payload = fetch_weather_payload(latitude=args.lat, longitude=args.lon)
    written = save_bronze_snapshot(
        payload=payload,
        output_root=args.data_dir,
        ingest_date=args.date,
    )
    print(f"Wrote Weather Bronze snapshot to {written}")


if __name__ == "__main__":
    main()