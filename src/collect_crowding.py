"""Dataset 5: Collect crowd-density observations via POST /seat/availability."""
import argparse
from datetime import datetime, timezone
import pandas as pd
import requests

from config import CITY, DEFAULT_HEADERS, ENDPOINTS, PROCESSED_DIR

CROWDING_LABELS = {
    0: "low",     # seats available
    3: "low",     # seats available (variant code)
    1: "medium",  # standing space only
    4: "medium",  # standing space only (variant code)
    2: "high",    # overcrowded / no seats
    5: "high",    # overcrowded / no seats (variant code)
}


def fetch_crowding(vehicle_numbers: list[str], batch_size: int = 50) -> pd.DataFrame:
    headers = {**DEFAULT_HEADERS, "mode": "2"}
    observed_at = datetime.now(timezone.utc).isoformat()
    rows = []

    for i in range(0, len(vehicle_numbers), batch_size):
        batch = vehicle_numbers[i : i + batch_size]
        payload = {
            "deviceId": "generic-client",
            "cityId": CITY,
            "maxDelay": 60,
            "mode": 2,
            "occupancyFactor": 100,
            "vehicle": [{"number": v} for v in batch],
        }
        resp = requests.post(
            ENDPOINTS["seat_availability"],
            json=payload,
            headers=headers,
            timeout=20,
        )
        resp.raise_for_status()
        data = resp.json() or {}
        for item in data.get("vehicle") or []:
            code = item.get("status")
            rows.append({
                "vehicle_number": item.get("number"),
                "status_code": code,
                "crowding_level": CROWDING_LABELS.get(code, "unknown"),
                "observed_at": observed_at,
            })

    df = pd.DataFrame(rows)
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    out_path = PROCESSED_DIR / "crowding_observations.parquet"
    if out_path.exists():
        existing = pd.read_parquet(out_path)
        df = pd.concat([existing, df], ignore_index=True)
    df.to_parquet(out_path, index=False)
    print(f"Saved {len(rows)} new crowding observations (total {len(df):,}) -> {out_path}")
    return df


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--vehicles",
        nargs="+",
        default=["KA51AJ8574", "KA51AJ8907", "KA57F3362", "KA57F0175", "KA57F6200"],
        help="Vehicle registration numbers (vNo)",
    )
    args = parser.parse_args()
    df = fetch_crowding(args.vehicles)
    print(df.tail(len(args.vehicles)).to_string(index=False))

