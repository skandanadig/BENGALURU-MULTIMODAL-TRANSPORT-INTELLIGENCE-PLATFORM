"""Parser, normalizer, and validator for live BMTC Socket.IO telemetry messages.

Supports both:
1. Snapshot messages (`requestId` present, `res` maps stream_key -> JSON string)
2. Incremental messages (`requestId` absent/None, `res` maps stream_key -> JSON string
   OR contains vehicle telemetry fields directly)

Preserves original source fields without fabricating missing values.
"""
import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from config import PROCESSED_DIR

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

NORMALIZED_COLUMNS = [
    "vehicle_number",
    "latitude",
    "longitude",
    "bearing",
    "eta_seconds",
    "is_halted",
    "telemetry_timestamp",
    "next_stop_id",
    "previous_stop_id",
    "previous_stop_timestamp",
    "terminal_stop_id",
    "operator_id",
    "subscribed_route_id",
    "received_at",
    "message_type",
    "stream_key",
    "telemetry_timestamp_ms",
    "previous_stop_timestamp_ms",
    "raw_hvno",
]


def _epoch_ms_to_utc_iso(value: Any) -> Optional[str]:
    if value is None:
        return None
    try:
        ms = int(value)
        if ms <= 0:
            return None
        return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat()
    except (TypeError, ValueError, OSError):
        return None


def _extract_route_id(ref: Optional[str]) -> Optional[str]:
    if not isinstance(ref, str):
        return None
    if ref.startswith("routes:"):
        return ref.split(":", 1)[1] or None
    return None


def _normalize_vehicle_record(
    vehicle: dict[str, Any],
    *,
    subscribed_route_id: Optional[str],
    received_at: str,
    message_type: str,
    stream_key: Optional[str],
) -> dict[str, Any]:
    ts_ms = vehicle.get("tS")
    ps_ts_ms = vehicle.get("psTime")

    return {
        "vehicle_number": vehicle.get("vNo"),
        "latitude": vehicle.get("_latitude"),
        "longitude": vehicle.get("_longitude"),
        "bearing": vehicle.get("bearing"),
        "eta_seconds": vehicle.get("eta"),
        "is_halted": vehicle.get("_isHalted"),
        "telemetry_timestamp": _epoch_ms_to_utc_iso(ts_ms),
        "next_stop_id": vehicle.get("sId"),
        "previous_stop_id": vehicle.get("psId"),
        "previous_stop_timestamp": _epoch_ms_to_utc_iso(ps_ts_ms),
        "terminal_stop_id": vehicle.get("lSId"),
        "operator_id": vehicle.get("opId"),
        "subscribed_route_id": subscribed_route_id,
        "received_at": received_at,
        "message_type": message_type,
        "stream_key": stream_key,
        "telemetry_timestamp_ms": ts_ms,
        "previous_stop_timestamp_ms": ps_ts_ms,
        "raw_hvno": vehicle.get("hVNo"),
    }


def parse_message(raw_data: Any, received_at: str) -> tuple[str, list[dict[str, Any]]]:
    """Parse one raw Socket.IO `message` payload into (message_type, normalized_rows)."""
    if isinstance(raw_data, str):
        try:
            msg = json.loads(raw_data)
        except json.JSONDecodeError as exc:
            logger.warning("Failed to parse outer JSON message: %s", exc)
            return "invalid", []
    elif isinstance(raw_data, dict):
        msg = raw_data
    else:
        return "invalid", []

    ref = msg.get("ref")
    subscribed_route_id = _extract_route_id(ref)
    res = msg.get("res")
    request_id = msg.get("requestId")

    message_type = "snapshot" if request_id is not None else "incremental"

    if not isinstance(res, dict):
        return message_type, []

    if not res:
        return message_type, []

    rows: list[dict[str, Any]] = []

    # Format A: Flat vehicle object directly inside `res`
    if "vNo" in res or "_latitude" in res:
        rows.append(
            _normalize_vehicle_record(
                res,
                subscribed_route_id=subscribed_route_id,
                received_at=received_at,
                message_type=message_type,
                stream_key=None,
            )
        )
        return message_type, rows

    # Format B: Dict mapping stream_key -> JSON string (or dict)
    for stream_key, val in res.items():
        vehicle: Any = val
        if isinstance(val, str):
            try:
                vehicle = json.loads(val)
            except json.JSONDecodeError as exc:
                logger.warning("Failed to parse vehicle JSON for stream_key=%s: %s", stream_key, exc)
                continue
        if isinstance(vehicle, dict):
            rows.append(
                _normalize_vehicle_record(
                    vehicle,
                    subscribed_route_id=subscribed_route_id,
                    received_at=received_at,
                    message_type=message_type,
                    stream_key=stream_key,
                )
            )

    return message_type, rows


def parse_events(events: list[dict[str, Any]]) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Parse a list of `{'received_at_utc': ..., 'data': ...}` events and validate."""
    all_rows: list[dict[str, Any]] = []
    msg_counts = {"snapshot": 0, "incremental": 0, "invalid": 0}

    for ev in events:
        received_at = ev.get("received_at_utc") or ev.get("received_at") or ""
        raw_data = ev.get("data") if "data" in ev else ev.get("payload")
        mtype, rows = parse_message(raw_data, received_at)
        msg_counts[mtype] = msg_counts.get(mtype, 0) + 1
        all_rows.extend(rows)

    df = pd.DataFrame(all_rows, columns=NORMALIZED_COLUMNS) if all_rows else pd.DataFrame(columns=NORMALIZED_COLUMNS)

    total_parsed = len(df)
    if total_parsed > 0:
        valid_lat = df["latitude"].apply(lambda x: isinstance(x, (int, float)) and -90.0 <= x <= 90.0)
        valid_lon = df["longitude"].apply(lambda x: isinstance(x, (int, float)) and -180.0 <= x <= 180.0)
        invalid_coords = int((~(valid_lat & valid_lon)).sum())
        missing_ts = int(df["telemetry_timestamp"].isna().sum())
        dedup_subset = ["vehicle_number", "telemetry_timestamp_ms", "subscribed_route_id"]
        dup_mask = df.duplicated(subset=dedup_subset, keep="first")
        duplicates = int(dup_mask.sum())
        df_dedup = df.loc[~dup_mask].reset_index(drop=True)
        unique_vehicles = int(df_dedup["vehicle_number"].dropna().nunique())
    else:
        invalid_coords = 0
        missing_ts = 0
        duplicates = 0
        df_dedup = df
        unique_vehicles = 0

    report = {
        "total_messages_received": len(events),
        "snapshot_messages": msg_counts["snapshot"],
        "incremental_messages": msg_counts["incremental"],
        "invalid_messages": msg_counts["invalid"],
        "total_parsed_observations": total_parsed,
        "duplicate_records": duplicates,
        "observations_after_dedup": len(df_dedup),
        "unique_vehicles": unique_vehicles,
        "invalid_coordinates": invalid_coords,
        "missing_timestamps": missing_ts,
    }
    return df_dedup, report


def save_partitioned_parquet(df: pd.DataFrame, base_dir: Optional[Path] = None, run_tag: Optional[str] = None) -> list[Path]:
    """Save normalized observations partitioned by UTC date (`date=YYYY-MM-DD`)."""
    if df.empty:
        return []
    out_root = base_dir or (PROCESSED_DIR / "live_positions")
    tag = run_tag or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    # Partition by reception date (UTC) so every row has a valid partition
    dates = pd.to_datetime(df["received_at"], utc=True, errors="coerce").dt.strftime("%Y-%m-%d").fillna("unknown")
    written: list[Path] = []
    for date_str, group in df.groupby(dates):
        part_dir = out_root / f"date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        out_path = part_dir / f"live_positions_{tag}.parquet"
        group.to_parquet(out_path, index=False)
        written.append(out_path)
    return written


def load_capture_file(path: Path) -> list[dict[str, Any]]:
    if path.suffix == ".jsonl":
        events = []
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    events.append(json.loads(line))
        return events
    raw = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(raw, dict) and "events" in raw:
        return raw["events"]
    if isinstance(raw, list):
        return raw
    raise ValueError(f"Unrecognized capture format in {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse and validate raw BMTC Socket.IO captures.")
    parser.add_argument("--input", required=True, help="Path to raw JSON or JSONL capture file")
    parser.add_argument("--save", action="store_true", help="Write normalized observations to partitioned Parquet")
    parser.add_argument("--report-out", default=None, help="Optional path to save validation report JSON")
    args = parser.parse_args()

    in_path = Path(args.input)
    events = load_capture_file(in_path)
    df, report = parse_events(events)

    print("=== Live Telemetry Validation Report ===")
    print(json.dumps(report, indent=2))

    if args.save and not df.empty:
        tag = in_path.stem.replace("socket_capture_", "")
        paths = save_partitioned_parquet(df, run_tag=tag)
        for p in paths:
            logger.info("Saved %d rows -> %s", len(df), p)

    if args.report_out:
        out_r = Path(args.report_out)
        out_r.parent.mkdir(parents=True, exist_ok=True)
        out_r.write_text(json.dumps(report, indent=2), encoding="utf-8")
        logger.info("Saved validation report -> %s", out_r)


if __name__ == "__main__":
    main()

