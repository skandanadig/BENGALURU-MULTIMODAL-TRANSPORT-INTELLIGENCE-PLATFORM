"""Spatial and temporal analytics engine for Phase 2 Geographic Intelligence.

Zero extra dependencies (uses pandas + stdlib).
Enforces analytical correctness:
- Bus density counts UNIQUE vehicles (never repeated GPS pings).
- Crowding heatmap excludes stale crowding by default and keeps `unknown` separate.
- Route-segment crowding projects vehicles onto polyline segments; unsampled
  segments are explicitly marked `insufficient_data`.
- Temporal Hour-of-Day (IST) x Route heatmap caches historical Parquet reads
  and excludes `unknown` from proportion denominators while reporting its count.
"""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from config import PROCESSED_DIR

IST_OFFSET = pd.Timedelta(hours=5, minutes=30)

_TEMPORAL_CACHE: dict[str, Any] = {"loaded_at": None, "df": None, "meta": {}}


def compute_bus_density_grid(
    vehicles: list[dict[str, Any]],
    *,
    window_minutes: int = 15,
    cell_deg: float = 0.006,
    exclude_stale: bool = True,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Aggregate unique live vehicles into geographic grid cells (~660 m)."""
    now = datetime.now(timezone.utc)
    seen_latest: dict[str, dict[str, Any]] = {}
    excluded_stale = 0
    excluded_window = 0

    for v in vehicles:
        vno = v.get("vehicle_number")
        lat, lon = v.get("latitude"), v.get("longitude")
        if not vno or lat is None or lon is None:
            continue
        if exclude_stale and v.get("freshness") == "stale":
            excluded_stale += 1
            continue
        ts_str = v.get("telemetry_timestamp") or v.get("received_at")
        if ts_str and window_minutes > 0:
            try:
                age_min = (now - pd.to_datetime(ts_str, utc=True)).total_seconds() / 60.0
                if age_min > window_minutes:
                    excluded_window += 1
                    continue
            except Exception:
                pass
        prev = seen_latest.get(vno)
        if prev is None or str(ts_str or "") >= str(prev.get("telemetry_timestamp") or ""):
            seen_latest[vno] = v

    cells: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    for v in seen_latest.values():
        key = (int(round(float(v["latitude"]) / cell_deg)), int(round(float(v["longitude"]) / cell_deg)))
        cells[key].append(v)

    max_cnt = max((len(vs) for vs in cells.values()), default=1)
    grid: list[dict[str, Any]] = []
    for (gy, gx), vs in cells.items():
        cnt = len(vs)
        grid.append({
            "lat": round(gy * cell_deg, 5),
            "lon": round(gx * cell_deg, 5),
            "unique_vehicles": cnt,
            "intensity": round(cnt / max_cnt, 3),
            "routes": sorted({str(x.get("subscribed_route_id")) for x in vs if x.get("subscribed_route_id")}),
        })

    stats = {
        "eligible_unique_vehicles": len(seen_latest),
        "grid_cells": len(grid),
        "excluded_stale": excluded_stale,
        "excluded_outside_window": excluded_window,
        "window_minutes": window_minutes,
        "cell_deg": cell_deg,
    }
    return grid, stats


def compute_crowding_heatmap_points(
    vehicles: list[dict[str, Any]],
    *,
    include_stale: bool = False,
    include_unknown: bool = True,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return crowding points strictly from actual crowding observations."""
    points: list[dict[str, Any]] = []
    excluded_stale = 0
    excluded_unknown = 0
    status_counts: Counter[str] = Counter()
    freshness_counts: Counter[str] = Counter()

    for v in vehicles:
        lat, lon = v.get("latitude"), v.get("longitude")
        if lat is None or lon is None:
            continue
        c_status = v.get("crowding_status") or "unknown"
        c_fresh = v.get("crowding_freshness") or "unknown"

        if not include_stale and c_fresh == "stale":
            excluded_stale += 1
            continue
        if not include_unknown and c_status == "unknown":
            excluded_unknown += 1
            continue

        status_counts[c_status] += 1
        freshness_counts[c_fresh] += 1
        points.append({
            "vehicle_number": v.get("vehicle_number"),
            "route_id": v.get("subscribed_route_id"),
            "lat": float(lat),
            "lon": float(lon),
            "crowding_status": c_status,
            "crowding_freshness": c_fresh,
            "observed_at": v.get("crowding_observed_at"),
        })

    stats = {
        "contributing_vehicles": len(points),
        "excluded_stale": excluded_stale,
        "excluded_unknown": excluded_unknown,
        "status_counts": dict(status_counts),
        "freshness_counts": dict(freshness_counts),
    }
    return points, stats


def compute_route_segments(
    coords: list[list[float]],
    vehicles: list[dict[str, Any]],
    *,
    num_segments: int = 12,
    max_dist_deg: float = 0.015,
) -> list[dict[str, Any]]:
    """Split a route polyline into segments and project eligible vehicles onto nearest segment."""
    if not coords or len(coords) < 2:
        return []

    n = min(num_segments, max(1, len(coords) - 1))
    step = (len(coords) - 1) / n
    segments: list[dict[str, Any]] = []
    for i in range(n):
        start_idx = int(round(i * step))
        end_idx = int(round((i + 1) * step))
        if end_idx <= start_idx:
            end_idx = min(start_idx + 1, len(coords) - 1)
        seg_coords = coords[start_idx : end_idx + 1]
        mid = seg_coords[len(seg_coords) // 2]
        segments.append({
            "segment_index": i,
            "coords": seg_coords,
            "mid_lat": mid[0],
            "mid_lon": mid[1],
            "counts": Counter(),
            "vehicles": [],
        })

    for v in vehicles:
        vlat, vlon = v.get("latitude"), v.get("longitude")
        if vlat is None or vlon is None:
            continue
        best_i = None
        best_d = max_dist_deg
        for seg in segments:
            d = ((float(vlat) - seg["mid_lat"]) ** 2 + (float(vlon) - seg["mid_lon"]) ** 2) ** 0.5
            if d < best_d:
                best_d = d
                best_i = seg["segment_index"]
        if best_i is not None:
            cs = v.get("crowding_status") or "unknown"
            segments[best_i]["counts"][cs] += 1
            segments[best_i]["vehicles"].append(v.get("vehicle_number"))

    output: list[dict[str, Any]] = []
    for seg in segments:
        cnts = seg["counts"]
        known_total = cnts["seats_available"] + cnts["standing_only"] + cnts["overcrowded"]
        if known_total == 0:
            dominant = "insufficient_data"
        elif cnts["overcrowded"] > 0 and cnts["overcrowded"] >= cnts["standing_only"]:
            dominant = "overcrowded"
        elif cnts["standing_only"] >= cnts["seats_available"]:
            dominant = "standing_only"
        else:
            dominant = "seats_available"

        output.append({
            "segment_index": seg["segment_index"],
            "coords": seg["coords"],
            "sample_size": len(seg["vehicles"]),
            "dominant_status": dominant,
            "counts": dict(cnts),
            "vehicles": seg["vehicles"],
        })
    return output


def load_historical_temporal_df(force_reload: bool = False) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Load and cache historical crowding joined with vehicle -> subscribed_route_id (IST hours)."""
    if not force_reload and _TEMPORAL_CACHE["df"] is not None:
        return _TEMPORAL_CACHE["df"], _TEMPORAL_CACHE["meta"]

    live_files = sorted((PROCESSED_DIR / "live_positions").rglob("*.parquet"))
    crowd_files = sorted((PROCESSED_DIR / "crowding_observations").rglob("*.parquet"))
    if not live_files or not crowd_files:
        return pd.DataFrame(), {"live_files": len(live_files), "crowd_files": len(crowd_files)}

    live_df = pd.concat(
        [pd.read_parquet(f, columns=["vehicle_number", "subscribed_route_id"]) for f in live_files],
        ignore_index=True,
    )
    # Most common subscribed_route_id per vehicle across historical runs
    vno_to_route = (
        live_df.dropna(subset=["vehicle_number", "subscribed_route_id"])
        .groupby("vehicle_number")["subscribed_route_id"]
        .agg(lambda s: s.mode().iloc[0] if not s.mode().empty else s.iloc[0])
        .to_dict()
    )

    crowd_df = pd.concat(
        [pd.read_parquet(f, columns=["vehicle_number", "crowding_status", "observed_at"]) for f in crowd_files],
        ignore_index=True,
    )
    crowd_df = crowd_df.drop_duplicates(subset=["vehicle_number", "observed_at"]).copy()
    crowd_df["route_id"] = crowd_df["vehicle_number"].map(vno_to_route)
    crowd_df = crowd_df.dropna(subset=["route_id", "observed_at"]).copy()

    ts_utc = pd.to_datetime(crowd_df["observed_at"], utc=True, errors="coerce")
    ts_ist = ts_utc + IST_OFFSET
    crowd_df["hour_ist"] = ts_ist.dt.hour
    crowd_df["date_ist"] = ts_ist.dt.strftime("%Y-%m-%d")

    meta = {
        "live_files": len(live_files),
        "crowd_files": len(crowd_files),
        "total_dedup_observations": len(crowd_df),
        "unique_vehicles": int(crowd_df["vehicle_number"].nunique()),
        "dates_ist": sorted(crowd_df["date_ist"].dropna().unique().tolist()),
        "hours_ist": sorted(int(h) for h in crowd_df["hour_ist"].dropna().unique().tolist()),
    }
    _TEMPORAL_CACHE["df"] = crowd_df
    _TEMPORAL_CACHE["meta"] = meta
    _TEMPORAL_CACHE["loaded_at"] = datetime.now(timezone.utc).isoformat()
    return crowd_df, meta


def compute_temporal_heatmap(
    metric: str = "overcrowded",
    top_n_routes: int = 12,
    route_names: Optional[dict[str, str]] = None,
) -> dict[str, Any]:
    """Compute Hour-of-Day (IST) x Route crowding proportion matrix.

    Excludes `unknown` from proportion denominators, while reporting its count.
    """
    df, meta = load_historical_temporal_df()
    if df.empty:
        return {"hours": [], "routes": [], "data": [], "meta": meta}

    names = route_names or {}
    top_routes = df["route_id"].value_counts().head(top_n_routes).index.tolist()[::-1]
    sub = df[df["route_id"].isin(top_routes)]
    hours = sorted(int(h) for h in sub["hour_ist"].dropna().unique().tolist())

    cells = []
    for y_idx, rid in enumerate(top_routes):
        r_sub = sub[sub["route_id"] == rid]
        for x_idx, hr in enumerate(hours):
            cell = r_sub[r_sub["hour_ist"] == hr]
            if cell.empty:
                continue
            vc = cell["crowding_status"].value_counts()
            unknown_cnt = int(vc.get("unknown", 0))
            known_total = int(len(cell) - unknown_cnt)
            if known_total <= 0:
                continue
            target_cnt = int(vc.get(metric, 0))
            pct = round((target_cnt / known_total) * 100.0, 1)
            cells.append({
                "value": [x_idx, y_idx, pct],
                "total_obs": int(len(cell)),
                "known_obs": known_total,
                "unknown_obs": unknown_cnt,
                "unique_vehicles": int(cell["vehicle_number"].nunique()),
            })

    return {
        "hours": [f"{h:02d}:00 IST" for h in hours],
        "routes": [f"{names.get(r, r).split(' (')[0]} [{r}]" for r in top_routes],
        "data": cells,
        "metric": metric,
        "meta": meta,
    }
