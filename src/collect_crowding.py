"""Dataset 5: Collect crowd-density observations via POST /seat/availability.

Features:
- Batch requests with retry + exponential backoff
- Raw unmodified API responses saved to append-only JSONL under data/raw/crowding/
- Normalized observations saved to date-partitioned Parquet under data/processed/crowding_observations/
- Preserves unknown crowding statuses and never overwrites previous files
"""
import argparse
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd
import requests

from config import CITY, DEFAULT_HEADERS, ENDPOINTS, PROCESSED_DIR, RAW_DIR

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

CROWDING_STATUS_MAP = {
    0: "seats_available",
    3: "seats_available",
    1: "standing_only",
    4: "standing_only",
    2: "overcrowded",
    5: "overcrowded",
}

CROWDING_COLUMNS = [
    "vehicle_number",
    "crowding_status",
    "crowding_status_raw",
    "observed_at",
    "received_at",
    "request_timestamp",
    "response_timestamp",
    "source",
    "api_status",
]


def _append_jsonl(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")


def fetch_crowding_batch(
    vehicle_numbers: list[str],
    *,
    raw_jsonl_path: Optional[Path] = None,
    timeout_s: int = 15,
    max_retries: int = 3,
    backoff_base_s: float = 1.5,
    endpoint_url: Optional[str] = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Query POST /seat/availability for one batch of vehicles with retry & backoff.

    Returns (normalized_rows, stats_dict).
    """
    url = endpoint_url or ENDPOINTS["seat_availability"]
    headers = {**DEFAULT_HEADERS, "mode": "2"}
    payload = {
        "deviceId": "generic-client",
        "cityId": CITY,
        "maxDelay": 60,
        "mode": 2,
        "occupancyFactor": 100,
        "vehicle": [{"number": v} for v in vehicle_numbers],
    }

    last_error: Optional[str] = None
    attempts = 0
    for attempt in range(1, max_retries + 1):
        attempts = attempt
        req_ts = datetime.now(timezone.utc).isoformat()
        try:
            resp = requests.post(url, json=payload, headers=headers, timeout=timeout_s)
            resp_ts = datetime.now(timezone.utc).isoformat()
            http_status = resp.status_code

            try:
                body = resp.json()
            except ValueError:
                body = None

            if raw_jsonl_path is not None:
                _append_jsonl(
                    raw_jsonl_path,
                    {
                        "request_timestamp": req_ts,
                        "response_timestamp": resp_ts,
                        "attempt": attempt,
                        "http_status": http_status,
                        "requested_vehicles": vehicle_numbers,
                        "response_body": body if body is not None else resp.text[:1000],
                    },
                )

            if resp.ok and isinstance(body, dict):
                rows = []
                returned_vnos = set()
                for item in body.get("vehicle") or []:
                    vno = item.get("number")
                    raw_code = item.get("status")
                    if vno:
                        returned_vnos.add(vno)
                    rows.append({
                        "vehicle_number": vno,
                        "crowding_status": CROWDING_STATUS_MAP.get(raw_code, "unknown"),
                        "crowding_status_raw": raw_code,
                        "observed_at": resp_ts,
                        "received_at": resp_ts,
                        "request_timestamp": req_ts,
                        "response_timestamp": resp_ts,
                        "source": "seat_availability_api",
                        "api_status": http_status,
                    })
                missing = [v for v in vehicle_numbers if v not in returned_vnos]
                return rows, {
                    "success": True,
                    "attempts": attempts,
                    "http_status": http_status,
                    "requested": len(vehicle_numbers),
                    "returned": len(rows),
                    "missing_vehicles": missing,
                }

            last_error = f"HTTP {http_status}"
            logger.warning("Crowding API non-OK response (%s), attempt %d/%d", last_error, attempt, max_retries)
        except requests.RequestException as exc:
            resp_ts = datetime.now(timezone.utc).isoformat()
            last_error = str(exc)
            logger.warning("Crowding API request error (%s), attempt %d/%d", last_error, attempt, max_retries)
            if raw_jsonl_path is not None:
                _append_jsonl(
                    raw_jsonl_path,
                    {
                        "request_timestamp": req_ts,
                        "response_timestamp": resp_ts,
                        "attempt": attempt,
                        "http_status": None,
                        "requested_vehicles": vehicle_numbers,
                        "error": last_error,
                    },
                )

        if attempt < max_retries:
            sleep_s = backoff_base_s ** attempt
            time.sleep(sleep_s)

    return [], {
        "success": False,
        "attempts": attempts,
        "error": last_error,
        "requested": len(vehicle_numbers),
        "returned": 0,
        "missing_vehicles": list(vehicle_numbers),
    }


def save_crowding_parquet(rows: list[dict[str, Any]], run_tag: Optional[str] = None) -> list[Path]:
    """Deduplicate genuine duplicates and write date-partitioned Parquet."""
    if not rows:
        return []
    df = pd.DataFrame(rows, columns=CROWDING_COLUMNS)
    df = df.drop_duplicates(subset=["vehicle_number", "observed_at", "source"], keep="first").reset_index(drop=True)

    tag = run_tag or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_root = PROCESSED_DIR / "crowding_observations"
    dates = pd.to_datetime(df["observed_at"], utc=True, errors="coerce").dt.strftime("%Y-%m-%d").fillna("unknown")

    written: list[Path] = []
    for date_str, group in df.groupby(dates):
        part_dir = out_root / f"date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        out_path = part_dir / f"crowding_observations_{tag}.parquet"
        group.to_parquet(out_path, index=False)
        written.append(out_path)
    return written


def fetch_crowding(vehicle_numbers: list[str], batch_size: int = 50, run_tag: Optional[str] = None) -> pd.DataFrame:
    tag = run_tag or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    raw_jsonl = RAW_DIR / "crowding" / f"crowding_raw_{tag}.jsonl"
    all_rows: list[dict[str, Any]] = []

    for i in range(0, len(vehicle_numbers), batch_size):
        batch = vehicle_numbers[i : i + batch_size]
        rows, stats = fetch_crowding_batch(batch, raw_jsonl_path=raw_jsonl)
        all_rows.extend(rows)
        logger.info("Crowding batch stats: %s", json.dumps(stats))

    paths = save_crowding_parquet(all_rows, run_tag=tag)
    for p in paths:
        logger.info("Saved crowding Parquet (%d rows) -> %s", len(all_rows), p)
    return pd.DataFrame(all_rows, columns=CROWDING_COLUMNS)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Query BMTC crowding status via POST /seat/availability.")
    parser.add_argument(
        "--vehicles",
        nargs="+",
        default=["KA51AJ8574", "KA51AJ8907", "KA57F3362", "KA57F0175", "KA57F6200"],
        help="Vehicle registration numbers (vNo)",
    )
    parser.add_argument("--batch-size", type=int, default=50)
    args = parser.parse_args()
    df = fetch_crowding(args.vehicles, batch_size=args.batch_size)
    if not df.empty:
        print(df[["vehicle_number", "crowding_status", "crowding_status_raw", "observed_at"]].to_string(index=False))
