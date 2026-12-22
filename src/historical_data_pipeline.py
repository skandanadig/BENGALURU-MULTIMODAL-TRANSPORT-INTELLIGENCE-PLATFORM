"""Phase 6.1.1 — Offline Historical GPS & Crowding Cleaning Pipeline.

Reads existing Parquet datasets immutably, produces clean idempotent outputs under
`data/processed/historical_clean/`, and generates a coverage & readiness JSON report.

Never modifies raw Parquet files, live_state.json, collectors, or Metro datasets.
"""
from __future__ import annotations

import glob
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from config import PROCESSED_DIR

IST = ZoneInfo("Asia/Kolkata")
CLEAN_DIR = PROCESSED_DIR / "historical_clean"
REPORT_PATH = Path("reports/phase6_1_1_historical_readiness.json")

# Bengaluru metropolitan bounding box (generous to include airport/suburbs)
LAT_MIN, LAT_MAX = 12.5, 13.5
LON_MIN, LON_MAX = 77.1, 78.2
MAX_STALE_SECONDS = 600.0
MAX_FUTURE_SECONDS = 60.0
MAX_SPEED_KMH = 140.0
CROWDING_JOIN_TOLERANCE_SECONDS = 180.0


def _haversine_km(lat1: np.ndarray, lon1: np.ndarray, lat2: np.ndarray, lon2: np.ndarray) -> np.ndarray:
    r = 6371.0
    p1, p2 = np.radians(lat1), np.radians(lat2)
    dp = np.radians(lat2 - lat1)
    dl = np.radians(lon2 - lon1)
    a = np.sin(dp / 2.0) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2.0) ** 2
    return 2.0 * r * np.arcsin(np.sqrt(np.clip(a, 0.0, 1.0)))


def clean_gps(
    df: pd.DataFrame,
    max_stale_s: float = MAX_STALE_SECONDS,
    max_future_s: float = MAX_FUTURE_SECONDS,
    max_speed_kmh: float = MAX_SPEED_KMH,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    stats: dict[str, Any] = {"raw_rows": int(len(df))}
    if df.empty:
        return df.copy(), stats

    work = df.copy()
    work["tel_ts"] = pd.to_datetime(work["telemetry_timestamp"], errors="coerce", utc=True)
    work["rec_ts"] = pd.to_datetime(work["received_at"], errors="coerce", utc=True)

    # 1. Required fields & coordinates
    valid_req = work["vehicle_number"].notna() & work["tel_ts"].notna() & work["rec_ts"].notna()
    stats["dropped_missing_keys_or_ts"] = int((~valid_req).sum())
    work = work[valid_req]

    valid_coord = (
        work["latitude"].notna()
        & work["longitude"].notna()
        & (work["latitude"].between(LAT_MIN, LAT_MAX))
        & (work["longitude"].between(LON_MIN, LON_MAX))
    )
    stats["dropped_invalid_coords"] = int((~valid_coord).sum())
    work = work[valid_coord]

    # 2. Timestamp consistency
    lag_s = (work["rec_ts"] - work["tel_ts"]).dt.total_seconds()
    is_stale = lag_s > max_stale_s
    is_future = lag_s < -max_future_s
    stats["dropped_stale_ts"] = int(is_stale.sum())
    stats["dropped_future_ts"] = int(is_future.sum())
    work = work[~(is_stale | is_future)]

    # 3. Deterministic deduplication on (vehicle_number, tel_ts), keeping earliest rec_ts
    work = work.sort_values(["vehicle_number", "tel_ts", "rec_ts"])
    dup_mask = work.duplicated(subset=["vehicle_number", "tel_ts"], keep=False)
    stats["rows_in_duplicate_groups"] = int(dup_mask.sum())
    if dup_mask.any():
        dups = work[dup_mask]
        coord_var = dups.groupby(["vehicle_number", "tel_ts"])[["latitude", "longitude"]].nunique()
        stats["conflicting_duplicate_keys"] = int(((coord_var["latitude"] > 1) | (coord_var["longitude"] > 1)).sum())
    else:
        stats["conflicting_duplicate_keys"] = 0

    before_dedup = len(work)
    work = work.drop_duplicates(subset=["vehicle_number", "tel_ts"], keep="first")
    stats["dropped_duplicates"] = int(before_dedup - len(work))

    # 4. Implausible GPS jump detection (per vehicle)
    work = work.sort_values(["vehicle_number", "tel_ts"]).reset_index(drop=True)
    prev_v = work["vehicle_number"].shift(1)
    prev_lat = work["latitude"].shift(1)
    prev_lon = work["longitude"].shift(1)
    prev_ts = work["tel_ts"].shift(1)
    same_v = work["vehicle_number"] == prev_v
    dt_h = (work["tel_ts"] - prev_ts).dt.total_seconds() / 3600.0
    dist_km = _haversine_km(
        prev_lat.fillna(0).to_numpy(dtype=float),
        prev_lon.fillna(0).to_numpy(dtype=float),
        work["latitude"].to_numpy(dtype=float),
        work["longitude"].to_numpy(dtype=float),
    )
    speed_kmh = np.where(same_v & (dt_h > 0), dist_km / np.where(dt_h > 0, dt_h, 1.0), 0.0)
    is_jump = same_v & (speed_kmh > max_speed_kmh)
    stats["dropped_gps_jumps"] = int(is_jump.sum())
    work = work[~is_jump].copy()

    ist = work["tel_ts"].dt.tz_convert(IST)
    work["date_ist"] = ist.dt.strftime("%Y-%m-%d")
    work["hour_ist"] = ist.dt.hour.astype(int)
    work["is_weekend"] = (ist.dt.weekday >= 5).astype(bool)

    stats["clean_rows"] = int(len(work))
    stats["unique_vehicles"] = int(work["vehicle_number"].nunique())
    stats["unique_routes"] = int(work["subscribed_route_id"].nunique()) if "subscribed_route_id" in work.columns else 0
    return work.reset_index(drop=True), stats


def clean_crowding(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, Any]]:
    stats: dict[str, Any] = {"raw_rows": int(len(df))}
    if df.empty:
        return df.copy(), stats

    work = df.copy()
    work["obs_ts"] = pd.to_datetime(work["observed_at"], errors="coerce", utc=True)
    work["rec_ts"] = pd.to_datetime(work["received_at"], errors="coerce", utc=True)
    valid = work["vehicle_number"].notna() & work["obs_ts"].notna()
    stats["dropped_missing_keys_or_ts"] = int((~valid).sum())
    work = work[valid]

    work = work.sort_values(["vehicle_number", "obs_ts", "rec_ts"])
    dup_mask = work.duplicated(subset=["vehicle_number", "obs_ts"], keep=False)
    stats["rows_in_duplicate_groups"] = int(dup_mask.sum())
    if dup_mask.any():
        sv = work[dup_mask].groupby(["vehicle_number", "obs_ts"])["crowding_status"].nunique()
        stats["conflicting_duplicate_keys"] = int((sv > 1).sum())
    else:
        stats["conflicting_duplicate_keys"] = 0

    before = len(work)
    work = work.drop_duplicates(subset=["vehicle_number", "obs_ts"], keep="first")
    stats["dropped_duplicates"] = int(before - len(work))

    ist = work["obs_ts"].dt.tz_convert(IST)
    work["date_ist"] = ist.dt.strftime("%Y-%m-%d")
    work["hour_ist"] = ist.dt.hour.astype(int)
    work["is_weekend"] = (ist.dt.weekday >= 5).astype(bool)

    stats["clean_rows"] = int(len(work))
    stats["unique_vehicles"] = int(work["vehicle_number"].nunique())
    stats["class_distribution"] = {str(k): int(v) for k, v in work["crowding_status"].value_counts(dropna=False).items()}
    return work.reset_index(drop=True), stats


def evaluate_backward_join(
    gps_clean: pd.DataFrame,
    crd_clean: pd.DataFrame,
    tolerance_seconds: float = CROWDING_JOIN_TOLERANCE_SECONDS,
) -> dict[str, Any]:
    if gps_clean.empty or crd_clean.empty:
        return {"matched_rows": 0, "total_gps_rows": int(len(gps_clean)), "match_ratio": 0.0}

    left = gps_clean[["vehicle_number", "tel_ts"]].sort_values("tel_ts")
    right = crd_clean[["vehicle_number", "obs_ts", "crowding_status"]].sort_values("obs_ts")
    merged = pd.merge_asof(
        left,
        right,
        left_on="tel_ts",
        right_on="obs_ts",
        by="vehicle_number",
        direction="backward",
        tolerance=pd.Timedelta(seconds=tolerance_seconds),
    )
    matched = merged["crowding_status"].notna()
    diffs = (merged.loc[matched, "tel_ts"] - merged.loc[matched, "obs_ts"]).dt.total_seconds()
    return {
        "total_gps_rows": int(len(left)),
        "matched_rows": int(matched.sum()),
        "unmatched_rows": int((~matched).sum()),
        "match_ratio": round(float(matched.mean()), 4),
        "tolerance_seconds": tolerance_seconds,
        "lag_seconds_median": round(float(diffs.median()), 1) if not diffs.empty else None,
        "lag_seconds_p95": round(float(diffs.quantile(0.95)), 1) if not diffs.empty else None,
    }


def run_pipeline(save_outputs: bool = True) -> dict[str, Any]:
    gps_files = sorted(glob.glob(str(PROCESSED_DIR / "live_positions" / "**" / "*.parquet"), recursive=True))
    crd_files = sorted(glob.glob(str(PROCESSED_DIR / "crowding_observations" / "**" / "*.parquet"), recursive=True))

    gps_raw = pd.concat([pd.read_parquet(f) for f in gps_files], ignore_index=True) if gps_files else pd.DataFrame()
    crd_raw = pd.concat([pd.read_parquet(f) for f in crd_files], ignore_index=True) if crd_files else pd.DataFrame()

    gps_clean, gps_stats = clean_gps(gps_raw)
    crd_clean, crd_stats = clean_crowding(crd_raw)
    join_stats = evaluate_backward_join(gps_clean, crd_clean)

    hours_present = sorted(int(h) for h in gps_clean["hour_ist"].unique()) if not gps_clean.empty else []
    missing_hours = [h for h in range(24) if h not in hours_present]

    report: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "gps_files": len(gps_files),
        "crowding_files": len(crd_files),
        "gps_cleaning": gps_stats,
        "crowding_cleaning": crd_stats,
        "backward_join": join_stats,
        "coverage": {
            "ist_hours_present": hours_present,
            "ist_hours_missing": missing_hours,
            "weekday_gps_rows": int((~gps_clean["is_weekend"]).sum()) if not gps_clean.empty else 0,
            "weekend_gps_rows": int(gps_clean["is_weekend"].sum()) if not gps_clean.empty else 0,
            "morning_peak_rows_07_10": int(gps_clean["hour_ist"].between(7, 10).sum()) if not gps_clean.empty else 0,
            "evening_peak_rows_17_20": int(gps_clean["hour_ist"].between(17, 20).sum()) if not gps_clean.empty else 0,
            "gps_rows_per_day": {str(k): int(v) for k, v in gps_clean["date_ist"].value_counts().sort_index().items()} if not gps_clean.empty else {},
        },
        "readiness_summary": {
            "ready_for_multi_day_collection": True,
            "recommended_collection_days_before_ml": "7-14 continuous days (including evening peak 17-20 IST and full weekend)",
        },
    }

    if save_outputs:
        CLEAN_DIR.mkdir(parents=True, exist_ok=True)
        if not gps_clean.empty:
            gps_clean.to_parquet(CLEAN_DIR / "gps_clean.parquet", index=False)
        if not crd_clean.empty:
            crd_clean.to_parquet(CLEAN_DIR / "crowding_clean.parquet", index=False)
        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")

    return report


if __name__ == "__main__":
    rep = run_pipeline(save_outputs=True)
    print(json.dumps(rep, indent=2))

