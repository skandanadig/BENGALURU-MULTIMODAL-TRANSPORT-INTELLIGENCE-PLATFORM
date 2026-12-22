"""BMTC Stop-to-Stop and Route Travel-Time Estimator (Phase 6.2 Baseline).

Built from audited historical GPS Parquet datasets (`data/processed/live_positions/`).
Because the current dataset spans ~18 hours on weekdays only (no evening peak or
weekends), this module intentionally implements the **defensible hierarchical
historical-median baseline** rather than overfitting a complex ML model.

All outputs are clearly labelled as historical estimates — NOT live GPS ETAs.
"""
from __future__ import annotations

import glob
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from config import PROCESSED_DIR

IST = ZoneInfo("Asia/Kolkata")
MIN_SEGMENT_SECONDS = 10.0
MAX_SEGMENT_SECONDS = 3600.0
MAX_STALE_GAP_SECONDS = 600.0
MIN_HOUR_SAMPLES = 3


def extract_segment_observations(
    gps_glob: Optional[str] = None,
) -> pd.DataFrame:
    """Load, clean, deduplicate historical GPS data and extract consecutive
    stop-to-stop segment travel-time observations.

    Uses `previous_stop_id` transitions recorded for the same
    `(vehicle_number, subscribed_route_id)` with `previous_stop_timestamp`,
    excluding stale upstream timestamps, duplicates, and implausible durations.
    """
    pattern = gps_glob or str(PROCESSED_DIR / "live_positions" / "**" / "*.parquet")
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        return pd.DataFrame(
            columns=[
                "route_id",
                "vehicle_number",
                "from_stop_id",
                "to_stop_id",
                "observed_at",
                "hour_ist",
                "is_weekend",
                "travel_seconds",
            ]
        )

    cols = [
        "vehicle_number",
        "subscribed_route_id",
        "previous_stop_id",
        "previous_stop_timestamp",
        "telemetry_timestamp",
        "received_at",
        "latitude",
        "longitude",
    ]
    dfs = []
    for f in files:
        try:
            dfs.append(pd.read_parquet(f, columns=cols))
        except Exception:
            continue
    if not dfs:
        return pd.DataFrame()

    df = pd.concat(dfs, ignore_index=True)

    # Drop invalid coordinates and missing identifiers
    df = df.dropna(
        subset=["vehicle_number", "subscribed_route_id", "previous_stop_id", "telemetry_timestamp", "received_at"]
    )
    df = df[(df["latitude"] != 0) & (df["longitude"] != 0)]

    # Deduplicate exact telemetry packets
    df = df.drop_duplicates(subset=["vehicle_number", "telemetry_timestamp"])

    # Parse timestamps and filter stale upstream device records
    df["tel_ts"] = pd.to_datetime(df["telemetry_timestamp"], errors="coerce", utc=True)
    df["rec_ts"] = pd.to_datetime(df["received_at"], errors="coerce", utc=True)
    df["prev_ts"] = pd.to_datetime(df["previous_stop_timestamp"], errors="coerce", utc=True)
    df = df.dropna(subset=["tel_ts", "rec_ts", "prev_ts"])
    df = df[(df["rec_ts"] - df["tel_ts"]).abs().dt.total_seconds() <= MAX_STALE_GAP_SECONDS]

    # Sort per vehicle + route chronologically by previous_stop_timestamp
    df = df.sort_values(["vehicle_number", "subscribed_route_id", "prev_ts"])

    # Keep only rows where previous_stop_id actually changed (one row per stop arrival)
    df["prev_row_stop"] = df.groupby(["vehicle_number", "subscribed_route_id"])["previous_stop_id"].shift(1)
    df["prev_row_ts"] = df.groupby(["vehicle_number", "subscribed_route_id"])["prev_ts"].shift(1)

    trans = df[
        df["prev_row_stop"].notna()
        & (df["previous_stop_id"] != df["prev_row_stop"])
    ].copy()

    trans["travel_seconds"] = (trans["prev_ts"] - trans["prev_row_ts"]).dt.total_seconds()
    trans = trans[
        (trans["travel_seconds"] >= MIN_SEGMENT_SECONDS)
        & (trans["travel_seconds"] <= MAX_SEGMENT_SECONDS)
    ]

    ist_ts = trans["prev_ts"].dt.tz_convert(IST)
    out = pd.DataFrame(
        {
            "route_id": trans["subscribed_route_id"].astype(str),
            "vehicle_number": trans["vehicle_number"].astype(str),
            "from_stop_id": trans["prev_row_stop"].astype(str),
            "to_stop_id": trans["previous_stop_id"].astype(str),
            "observed_at": trans["prev_ts"],
            "hour_ist": ist_ts.dt.hour.astype(int),
            "is_weekend": (ist_ts.dt.weekday >= 5).astype(bool),
            "travel_seconds": trans["travel_seconds"].astype(float),
        }
    ).reset_index(drop=True)
    return out


class TravelTimeEstimator:
    """Hierarchical historical-median baseline estimator for BMTC segments and routes."""

    def __init__(self, observations: Optional[pd.DataFrame] = None) -> None:
        self.observations = observations if observations is not None else extract_segment_observations()
        self.route_stops: dict[str, list[str]] = {}
        self._seg_hour_stats: dict[tuple[str, str, str, int], tuple[float, int]] = {}
        self._seg_stats: dict[tuple[str, str, str], tuple[float, int]] = {}
        self._load_route_stops()
        if not self.observations.empty:
            self._fit(self.observations)

    def _load_route_stops(self) -> None:
        rs_path = PROCESSED_DIR / "route_stops.parquet"
        if not rs_path.exists():
            return
        rsdf = pd.read_parquet(rs_path, columns=["route_id", "stop_sequence", "stop_id"])
        rsdf = rsdf.sort_values(["route_id", "stop_sequence"])
        for rid, grp in rsdf.groupby("route_id"):
            self.route_stops[str(rid)] = [str(s) for s in grp["stop_id"].tolist()]

    def _fit(self, df: pd.DataFrame) -> None:
        self._seg_hour_stats.clear()
        self._seg_stats.clear()
        for (rid, fs, ts, hr), grp in df.groupby(["route_id", "from_stop_id", "to_stop_id", "hour_ist"]):
            self._seg_hour_stats[(str(rid), str(fs), str(ts), int(hr))] = (
                float(grp["travel_seconds"].median()),
                int(len(grp)),
            )
        for (rid, fs, ts), grp in df.groupby(["route_id", "from_stop_id", "to_stop_id"]):
            self._seg_stats[(str(rid), str(fs), str(ts))] = (
                float(grp["travel_seconds"].median()),
                int(len(grp)),
            )

    def predict_segment(
        self,
        route_id: str,
        from_stop_id: str,
        to_stop_id: str,
        at_time: Optional[datetime] = None,
    ) -> dict[str, Any]:
        ts = at_time.astimezone(IST) if at_time else datetime.now(IST)
        hour_ist = ts.hour
        rid, fs, tos = str(route_id), str(from_stop_id), str(to_stop_id)

        key_hr = (rid, fs, tos, hour_ist)
        if key_hr in self._seg_hour_stats and self._seg_hour_stats[key_hr][1] >= MIN_HOUR_SAMPLES:
            med, n = self._seg_hour_stats[key_hr]
            model = "historical_median_segment_hour"
            conf = "moderate" if n >= 10 else "low"
        elif (rid, fs, tos) in self._seg_stats:
            med, n = self._seg_stats[(rid, fs, tos)]
            model = "historical_median_segment_all_hours"
            conf = "low"
        else:
            return {
                "route_id": rid,
                "from_stop_id": fs,
                "to_stop_id": tos,
                "estimated_seconds": None,
                "estimated_minutes": None,
                "model_used": "unavailable",
                "sample_count": 0,
                "confidence": "unavailable",
                "estimate_type": "historical_estimate_not_live_eta",
                "prediction_timestamp": ts.isoformat(),
            }

        return {
            "route_id": rid,
            "from_stop_id": fs,
            "to_stop_id": tos,
            "estimated_seconds": round(med, 1),
            "estimated_minutes": round(med / 60.0, 2),
            "model_used": model,
            "sample_count": n,
            "confidence": conf,
            "estimate_type": "historical_estimate_not_live_eta",
            "prediction_timestamp": ts.isoformat(),
        }

    def estimate_multi_segment(
        self,
        route_id: str,
        stop_ids: list[str],
        at_time: Optional[datetime] = None,
    ) -> dict[str, Any]:
        ts = at_time.astimezone(IST) if at_time else datetime.now(IST)
        if len(stop_ids) < 2:
            return {
                "route_id": str(route_id),
                "segments": [],
                "total_estimated_seconds": None,
                "total_estimated_minutes": None,
                "covered_segments": 0,
                "total_segments": 0,
                "coverage_ratio": 0.0,
                "estimate_type": "historical_estimate_not_live_eta",
                "prediction_timestamp": ts.isoformat(),
            }

        segs = [
            self.predict_segment(route_id, stop_ids[i], stop_ids[i + 1], at_time=ts)
            for i in range(len(stop_ids) - 1)
        ]
        covered = [s for s in segs if s["estimated_seconds"] is not None]
        total_sec = sum(s["estimated_seconds"] for s in covered) if covered else None
        return {
            "route_id": str(route_id),
            "segments": segs,
            "total_estimated_seconds": round(total_sec, 1) if total_sec is not None else None,
            "total_estimated_minutes": round(total_sec / 60.0, 2) if total_sec is not None else None,
            "covered_segments": len(covered),
            "total_segments": len(segs),
            "coverage_ratio": round(len(covered) / len(segs), 3) if segs else 0.0,
            "estimate_type": "historical_estimate_not_live_eta",
            "prediction_timestamp": ts.isoformat(),
        }

    def estimate_route(
        self,
        route_id: str,
        at_time: Optional[datetime] = None,
    ) -> dict[str, Any]:
        stops = self.route_stops.get(str(route_id), [])
        return self.estimate_multi_segment(route_id, stops, at_time=at_time)


def evaluate_chronological(observations: Optional[pd.DataFrame] = None) -> dict[str, Any]:
    """Run a strict chronological 70% train / 30% test evaluation of the baseline."""
    df = observations if observations is not None else extract_segment_observations()
    if df.empty or len(df) < 10:
        return {"status": "insufficient_data", "total_observations": int(len(df))}

    df = df.sort_values("observed_at").reset_index(drop=True)
    split = int(len(df) * 0.7)
    train, test = df.iloc[:split], df.iloc[split:]

    est = TravelTimeEstimator(observations=train)
    errors_min: list[float] = []
    route_errors: dict[str, list[float]] = {}
    hour_errors: dict[int, list[float]] = {}

    for row in test.itertuples(index=False):
        pred = est.predict_segment(
            row.route_id,
            row.from_stop_id,
            row.to_stop_id,
            at_time=row.observed_at.to_pydatetime(),
        )
        if pred["estimated_seconds"] is None:
            continue
        err = abs(row.travel_seconds - pred["estimated_seconds"]) / 60.0
        errors_min.append(err)
        route_errors.setdefault(row.route_id, []).append(err)
        hour_errors.setdefault(int(row.hour_ist), []).append(err)

    if not errors_min:
        return {
            "status": "no_overlap_between_train_and_test",
            "train_rows": int(len(train)),
            "test_rows": int(len(test)),
        }

    arr = np.array(errors_min)
    per_route = sorted(
        [
            {"route_id": rid, "count": len(es), "mae_minutes": round(float(np.mean(es)), 2)}
            for rid, es in route_errors.items()
        ],
        key=lambda x: -x["mae_minutes"],
    )
    per_hour = {
        str(h): {"count": len(es), "mae_minutes": round(float(np.mean(es)), 2)}
        for h, es in sorted(hour_errors.items())
    }
    return {
        "status": "ok",
        "model": "hierarchical_historical_median_baseline",
        "train_rows": int(len(train)),
        "test_rows": int(len(test)),
        "covered_test_rows": int(len(errors_min)),
        "coverage_ratio": round(len(errors_min) / len(test), 3),
        "mae_minutes": round(float(np.mean(arr)), 2),
        "rmse_minutes": round(float(math.sqrt(np.mean(arr ** 2))), 2),
        "median_ae_minutes": round(float(np.median(arr)), 2),
        "worst_routes": per_route[:5],
        "best_routes": per_route[-5:],
        "per_hour_ist": per_hour,
        "limitations": [
            "Current historical GPS covers ~18 hours on weekdays only.",
            "No evening peak (16:00-20:59 IST) or weekend observations available.",
            "ML regressors (Random Forest / XGBoost) deferred until 7-14 days of data are collected.",
        ],
    }


if __name__ == "__main__":
    obs = extract_segment_observations()
    print(f"Extracted {len(obs)} cleaned consecutive stop-to-stop observations across {obs['route_id'].nunique()} routes.")
    res = evaluate_chronological(obs)
    import json
    print(json.dumps(res, indent=2))

