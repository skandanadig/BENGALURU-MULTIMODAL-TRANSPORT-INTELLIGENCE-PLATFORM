"""Dataset 3: Extract route metadata and timetable entries from POST /routedetails.

Parses `staticData.timeTable` (list of scheduled/frequency departure entries).
Preserves original source values for `isFrequency`, `wd`, and `extrapolated`
without reinterpreting bitmasks or extrapolated flags.
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd
import requests

from config import CLIENT_META, DEFAULT_HEADERS, ENDPOINTS, PROCESSED_DIR

PILOT_8_EXPECTED = {
    "WflFF29b": 70,
    "grfO68xv": 74,
    "zgEhXER9": 158,
    "9LafiQjd": 157,
    "O8oSF0Jc": 353,
    "5TOdeIPI": 389,
    "ksAQXR3Z": 72,
    "rbNeosYb": 71,
}

TIMETABLE_COLUMNS = [
    "route_id",
    "route_name",
    "start_time_seconds",
    "start_time_hhmmss",
    "is_frequency",
    "wd_bitmask",
    "extrapolated",
    "extracted_at",
]


def _seconds_to_hhmmss(value: Any) -> tuple[Optional[str], bool]:
    """Convert integer seconds since midnight to HH:MM:SS. Returns (formatted, is_valid)."""
    if value is None or isinstance(value, bool):
        return None, False
    try:
        secs = int(value)
    except (TypeError, ValueError):
        return None, False
    if secs < 0 or secs >= 86400:
        return None, False
    h, rem = divmod(secs, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}", True


def fetch_route_details_batch(route_ids: list[str]) -> dict:
    payload = {
        "location": {"lat": 12.91691, "lng": 77.62136},
        "meta": CLIENT_META,
        "routeIdsToVersionMap": {rid: 0 for rid in route_ids},
    }
    resp = requests.post(
        ENDPOINTS["route_details"],
        params={"isBackgroundSync": "false"},
        json=payload,
        headers=DEFAULT_HEADERS,
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json() or {}


def extract_timetables(
    route_ids: list[str],
    *,
    out_parquet: Path,
    report_path: Path,
    expected_counts: Optional[dict[str, int]] = None,
    batch_size: int = 25,
    delay_s: float = 0.3,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    extracted_at = datetime.now(timezone.utc).isoformat()
    rows: list[dict[str, Any]] = []
    malformed: list[dict[str, Any]] = []
    routes_missing_tt: list[str] = []
    invalid_time_count = 0

    for i in range(0, len(route_ids), batch_size):
        batch = route_ids[i : i + batch_size]
        data = fetch_route_details_batch(batch)
        routes_resp = data.get("routes") or []

        for r in routes_resp:
            rid = r.get("routeId")
            static = r.get("staticData") or {}
            route_name = static.get("route_name")
            tt = static.get("timeTable")

            if tt is None or not isinstance(tt, list):
                routes_missing_tt.append(str(rid))
                malformed.append({
                    "route_id": rid,
                    "reason": f"timeTable missing or not a list (type={type(tt).__name__})",
                })
                continue

            for idx, entry in enumerate(tt):
                if not isinstance(entry, dict):
                    malformed.append({
                        "route_id": rid,
                        "index": idx,
                        "reason": f"entry not a dict (type={type(entry).__name__})",
                        "raw": str(entry)[:200],
                    })
                    continue

                raw_secs = entry.get("start_time")
                hhmmss, is_valid = _seconds_to_hhmmss(raw_secs)
                if not is_valid:
                    invalid_time_count += 1
                    malformed.append({
                        "route_id": rid,
                        "index": idx,
                        "reason": f"invalid start_time={raw_secs!r}",
                        "raw": entry,
                    })

                rows.append({
                    "route_id": rid,
                    "route_name": route_name,
                    "start_time_seconds": raw_secs,
                    "start_time_hhmmss": hhmmss,
                    "is_frequency": entry.get("isFrequency"),
                    "wd_bitmask": entry.get("wd"),
                    "extrapolated": entry.get("extrapolated"),
                    "extracted_at": extracted_at,
                })

        if delay_s > 0 and i + batch_size < len(route_ids):
            time.sleep(delay_s)

    df = pd.DataFrame(rows, columns=TIMETABLE_COLUMNS)
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    out_parquet.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out_parquet, index=False)

    actual_counts = df.groupby("route_id").size().to_dict() if not df.empty else {}
    dup_count = (
        int(df.duplicated(subset=["route_id", "start_time_seconds", "is_frequency", "wd_bitmask"]).sum())
        if not df.empty
        else 0
    )

    count_comparison = {}
    if expected_counts:
        for rid, exp in expected_counts.items():
            act = int(actual_counts.get(rid, 0))
            count_comparison[rid] = {"expected": exp, "actual": act, "match": act == exp}

    report = {
        "extracted_at_utc": extracted_at,
        "output_parquet": str(out_parquet),
        "total_records": len(df),
        "distinct_route_ids": int(df["route_id"].nunique()) if not df.empty else 0,
        "per_route_counts": {k: int(v) for k, v in actual_counts.items()},
        "expected_vs_actual": count_comparison,
        "duplicate_records": dup_count,
        "invalid_or_missing_times": invalid_time_count,
        "routes_missing_timetable": routes_missing_tt,
        "malformed_record_count": len(malformed),
        "malformed_records": malformed[:50],
    }
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return df, report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract BMTC timetables from staticData.timeTable.")
    parser.add_argument("--routes", nargs="+", default=list(PILOT_8_EXPECTED.keys()))
    parser.add_argument("--out", default=str(PROCESSED_DIR / "pilot_8_timetables.parquet"))
    parser.add_argument("--report", default=str(PROCESSED_DIR / "pilot_8_timetables_validation.json"))
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--delay", type=float, default=0.3)
    args = parser.parse_args()

    expected = PILOT_8_EXPECTED if set(args.routes) == set(PILOT_8_EXPECTED.keys()) else None
    df, rep = extract_timetables(
        args.routes,
        out_parquet=Path(args.out),
        report_path=Path(args.report),
        expected_counts=expected,
        batch_size=args.batch_size,
        delay_s=args.delay,
    )
    print(json.dumps(rep, indent=2))
    if not df.empty:
        print("\nSample rows:")
        print(df.head(5).to_string(index=False))
