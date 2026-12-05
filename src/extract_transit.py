import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import requests


def build_sample_transit_records(
    ingest_date: str,
    route_id: str = "LINE_1",
) -> list[dict]:
    records = []
    for hour in range(24):
        ts = f"{ingest_date}T{hour:02d}:00:00Z"
        scheduled_trips = 12 if 6 <= hour <= 21 else 4
        is_peak = hour in (7, 8, 16, 17)
        base_delay = 3.5 if is_peak else 1.2
        delayed_trips = 3 if is_peak else 1
        records.append(
            {
                "timestamp_utc": ts,
                "route_id": route_id,
                "scheduled_trips": scheduled_trips,
                "delayed_trips": delayed_trips,
                "avg_delay_min": round(base_delay + (hour % 3) * 0.4, 2),
            }
        )
    return records


def fetch_transit_payload(
    ingest_date: str,
    route_id: str = "LINE_1",
    url: str | None = None,
    timeout_sec: int = 15,
) -> dict:
    if url:
        response = requests.get(
            url,
            params={"date": ingest_date, "route_id": route_id},
            timeout=timeout_sec,
        )
        response.raise_for_status()
        data = response.json()
        records = data.get("records") if isinstance(data, dict) else data
        if not isinstance(records, list):
            raise ValueError("Unexpected transit payload: expected a list of records")
        return {"route_id": route_id, "records": records}

    return {
        "route_id": route_id,
        "records": build_sample_transit_records(
            ingest_date=ingest_date, route_id=route_id
        ),
    }


def save_transit_bronze_snapshot(
    payload: dict,
    output_root: Path,
    ingest_date: str,
) -> Path:
    envelope = {
        "ingested_at_utc": datetime.now(UTC).isoformat(),
        "ingest_date": ingest_date,
        "source": "transit-feed",
        "payload": payload,
    }
    target_dir = output_root / "bronze" / "transit" / f"ingest_date={ingest_date}"
    target_dir.mkdir(parents=True, exist_ok=True)
    target_file = target_dir / "raw_transit.json"
    target_file.write_text(json.dumps(envelope, indent=2), encoding="utf-8")
    return target_file


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract raw transit data to Bronze")
    parser.add_argument(
        "--date",
        type=str,
        default=datetime.now(UTC).strftime("%Y-%m-%d"),
        help="Partition date in YYYY-MM-DD format",
    )
    parser.add_argument("--route-id", type=str, default="LINE_1")
    parser.add_argument(
        "--url", type=str, default=None, help="Optional transit JSON API endpoint"
    )
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    payload = fetch_transit_payload(
        ingest_date=args.date,
        route_id=args.route_id,
        url=args.url,
    )
    written = save_transit_bronze_snapshot(
        payload=payload,
        output_root=args.data_dir,
        ingest_date=args.date,
    )
    print(f"Wrote Transit Bronze snapshot to {written}")


if __name__ == "__main__":
    main()
