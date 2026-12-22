"""Deterministic schedule-driven Namma Metro train simulation.

Reuses:
- Official BMRCL frequency bands (data/processed/metro/official_timetable/)
- Phase 3.5 service-day engine (src/metro_schedule_engine.py)
- Static Metro lines, stations, sequences, and track shapes (data/processed/metro/)

DOES NOT simulate PINK Line (no official timetable).
DOES NOT claim live train telemetry — all positions are schedule-based simulations.
"""
import math
import re
from datetime import datetime
from typing import Any, Optional

import pandas as pd

from config import PROCESSED_DIR
from metro_schedule_engine import (
    AVAILABLE_LINES,
    IST,
    service_day_for_dt,
    to_ist,
)

DISCLAIMER = "METRO TRAIN POSITIONS — SCHEDULE-BASED SIMULATION"

# Configurable simulation assumptions (clearly documented, not official BMRCL timings)
AVG_INTERSTATION_RUN_S = 110.0  # seconds running between consecutive stations
STATION_DWELL_S = 25.0          # seconds stopped at each intermediate station
TERMINAL_TURNAROUND_S = 180.0   # seconds turnaround at terminal before retirement

LINE_COLORS = {
    "PURPLE": "#8C2877",
    "GREEN": "#009933",
    "YELLOW": "#FFDF00",
    "PINK": "#FF49A7",
}

_STATIC_CACHE: dict[str, Any] = {}


def _parse_headway_minutes(freq_raw: Any) -> Optional[float]:
    if not freq_raw or not isinstance(freq_raw, str):
        return None
    m = re.search(r"(\d+(?:\.\d+)?)", freq_raw)
    if not m:
        return None
    val = float(m.group(1))
    return val if val > 0 else None


def _hhmm_to_sec(hhmm: Any) -> Optional[int]:
    if not hhmm or not isinstance(hhmm, str) or ":" not in hhmm:
        return None
    try:
        h, m = int(hhmm.split(":")[0]), int(hhmm.split(":")[1])
        if 0 <= h <= 23 and 0 <= m <= 59:
            return h * 3600 + m * 60
    except ValueError:
        return None
    return None


def _haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _load_static() -> dict[str, Any]:
    if _STATIC_CACHE:
        return _STATIC_CACHE

    metro_dir = PROCESSED_DIR / "metro"
    tt_df = pd.read_parquet(metro_dir / "official_timetable" / "metro_timetable.parquet")
    st_df = pd.read_parquet(metro_dir / "metro_stations.parquet")
    ls_df = pd.read_parquet(metro_dir / "metro_line_stations.parquet")
    sh_df = pd.read_parquet(metro_dir / "metro_shapes.parquet")

    st_map = st_df.set_index("stop_id")[["stop_name", "stop_lat", "stop_lon"]].to_dict("index")

    # Build canonical direction tracks per (line_id, direction_id)
    tracks: dict[tuple[str, str], dict[str, Any]] = {}
    for (rid, did), grp in ls_df.groupby(["route_id", "direction_id"]):
        if rid not in AVAILABLE_LINES:
            continue
        grp = grp.sort_values("station_sequence")
        shape_id = str(grp.iloc[0]["shape_id"])
        headsign = str(grp.iloc[0]["trip_headsign"])
        stations = []
        for _, r in grp.iterrows():
            sid = str(r["station_id"])
            info = st_map.get(sid, {})
            stations.append({
                "station_id": sid,
                "name": info.get("stop_name", sid),
                "lat": float(info["stop_lat"]),
                "lon": float(info["stop_lon"]),
            })

        sh_sub = sh_df[sh_df["shape_id"].astype(str) == shape_id].sort_values("shape_pt_sequence")
        pts = [[float(r["shape_pt_lat"]), float(r["shape_pt_lon"])] for _, r in sh_sub.iterrows()]
        # Cumulative arc length along shape
        cum = [0.0]
        for i in range(1, len(pts)):
            cum.append(cum[-1] + _haversine_m(pts[i - 1][0], pts[i - 1][1], pts[i][0], pts[i][1]))
        total_len = cum[-1] if cum else 0.0

        tracks[(str(rid), str(did))] = {
            "line_id": str(rid),
            "direction_id": str(did),
            "headsign": headsign,
            "origin": stations[0]["name"] if stations else None,
            "destination": stations[-1]["name"] if stations else None,
            "stations": stations,
            "shape_pts": pts,
            "cum_dist": cum,
            "total_len": total_len,
        }

    _STATIC_CACHE["tt_df"] = tt_df
    _STATIC_CACHE["tracks"] = tracks
    return _STATIC_CACHE


def _interpolate_along_shape(pts: list[list[float]], cum: list[float], frac: float) -> tuple[float, float]:
    if not pts:
        return 0.0, 0.0
    if frac <= 0.0 or len(pts) == 1:
        return pts[0][0], pts[0][1]
    if frac >= 1.0 or cum[-1] <= 0:
        return pts[-1][0], pts[-1][1]
    target = frac * cum[-1]
    for i in range(1, len(cum)):
        if cum[i] >= target:
            seg = cum[i] - cum[i - 1]
            t = (target - cum[i - 1]) / seg if seg > 0 else 0.0
            lat = pts[i - 1][0] + t * (pts[i][0] - pts[i - 1][0])
            lon = pts[i - 1][1] + t * (pts[i][1] - pts[i - 1][1])
            return round(lat, 6), round(lon, 6)
    return pts[-1][0], pts[-1][1]


def _pick_track_for_origin(tracks: dict[tuple[str, str], dict[str, Any]], line_id: str, origin_name: str) -> Optional[dict[str, Any]]:
    orig_l = (origin_name or "").lower().strip()
    candidates = [t for (lid, _), t in tracks.items() if lid == line_id]
    if not candidates:
        return None
    for t in candidates:
        first_l = (t["origin"] or "").lower()
        if orig_l in first_l or first_l in orig_l or orig_l[:6] in first_l:
            return t
    return None


def simulate_trains(at_dt: Optional[datetime] = None) -> list[dict[str, Any]]:
    """Deterministically compute all simulated operating Metro trains at `at_dt`."""
    dt_ist = to_ist(at_dt)
    sday = service_day_for_dt(dt_ist)
    now_s = dt_ist.hour * 3600 + dt_ist.minute * 60 + dt_ist.second

    data = _load_static()
    tt_df = data["tt_df"]
    tracks = data["tracks"]

    sub = tt_df[(tt_df["service_day"] == sday) & (tt_df["record_type"] == "frequency_band")]
    trains: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for _, row in sub.iterrows():
        line_id = str(row["line_id"])
        if line_id not in AVAILABLE_LINES:
            continue
        origin = str(row.get("origin_station") or "")
        track = _pick_track_for_origin(tracks, line_id, origin)
        if not track:
            continue

        start_s = _hhmm_to_sec(row.get("start_time"))
        end_s = _hhmm_to_sec(row.get("end_time"))
        hw_min = _parse_headway_minutes(row.get("frequency_raw"))
        if start_s is None or end_s is None or hw_min is None:
            continue
        hw_s = max(60.0, hw_min * 60.0)

        n_stops = len(track["stations"])
        if n_stops < 2:
            continue
        seg_cycle_s = AVG_INTERSTATION_RUN_S + STATION_DWELL_S
        trip_duration_s = (n_stops - 1) * seg_cycle_s - STATION_DWELL_S

        # Only evaluate departures that could currently be active
        earliest_dep = max(start_s, int(now_s - trip_duration_s))
        # Align to deterministic schedule grid anchored at start_s
        k_start = max(0, int((earliest_dep - start_s) // hw_s))
        k_end = int((min(end_s, now_s) - start_s) // hw_s)

        for k in range(k_start, k_end + 1):
            dep_s = start_s + k * hw_s
            elapsed = now_s - dep_s
            if elapsed < 0 or elapsed > trip_duration_s:
                continue

            dep_h, rem = divmod(int(dep_s), 3600)
            dep_m = rem // 60
            train_id = f"{line_id}-{track['direction_id']}-{dep_h:02d}{dep_m:02d}"
            if train_id in seen_ids:
                continue
            seen_ids.add(train_id)

            seg_idx = min(n_stops - 2, int(elapsed // seg_cycle_s))
            in_seg = elapsed - seg_idx * seg_cycle_s

            if in_seg <= AVG_INTERSTATION_RUN_S:
                status = "in_transit"
                seg_frac = in_seg / AVG_INTERSTATION_RUN_S
                cur_station = track["stations"][seg_idx]["name"]
                next_station = track["stations"][seg_idx + 1]["name"]
            else:
                status = "dwelling_at_station"
                seg_frac = 1.0
                cur_station = track["stations"][seg_idx + 1]["name"]
                next_station = track["stations"][min(n_stops - 1, seg_idx + 2)]["name"]

            overall_frac = (seg_idx + seg_frac) / max(1, n_stops - 1)
            lat, lon = _interpolate_along_shape(track["shape_pts"], track["cum_dist"], overall_frac)

            trains.append({
                "train_id": train_id,
                "line_id": line_id,
                "line_color": LINE_COLORS.get(line_id, "#94a3b8"),
                "direction_id": track["direction_id"],
                "origin": track["origin"],
                "destination": track["destination"],
                "latitude": lat,
                "longitude": lon,
                "current_station": cur_station,
                "next_station": next_station,
                "progress_pct": round(seg_frac * 100.0, 1),
                "status": status,
                "simulation_timestamp": dt_ist.isoformat(),
                "source": "schedule_based_simulation",
                "disclaimer": DISCLAIMER,
            })

    return trains


def get_simulation_metadata(at_dt: Optional[datetime] = None) -> dict[str, Any]:
    dt_ist = to_ist(at_dt)
    trains = simulate_trains(at_dt=dt_ist)
    by_line: dict[str, int] = {}
    for t in trains:
        by_line[t["line_id"]] = by_line.get(t["line_id"], 0) + 1
    return {
        "enabled": True,
        "simulation_timestamp": dt_ist.isoformat(),
        "timezone": "Asia/Kolkata",
        "service_day": service_day_for_dt(dt_ist),
        "available_lines": AVAILABLE_LINES,
        "excluded_lines": ["PINK"],
        "operating_train_count": len(trains),
        "trains_by_line": by_line,
        "assumptions": {
            "avg_interstation_run_seconds": AVG_INTERSTATION_RUN_S,
            "station_dwell_seconds": STATION_DWELL_S,
            "terminal_turnaround_seconds": TERMINAL_TURNAROUND_S,
        },
        "disclaimer": DISCLAIMER,
        "limitations": [
            "Positions are deterministically simulated from official frequency bands, NOT live BMRCL GPS.",
            "PINK Line is excluded because no official timetable is available.",
        ],
    }

