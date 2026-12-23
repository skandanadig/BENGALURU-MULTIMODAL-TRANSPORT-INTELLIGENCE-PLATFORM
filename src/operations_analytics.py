"""Real-time BMTC Operations Analytics: Bus Bunching & Live Speed/Congestion.

Lightweight, zero-new-dependency module over the existing live vehicle state.
- Bus bunching: detects pairs of active buses on the same route within <= 300 m.
- Live speed: computes EMA-smoothed km/h from consecutive (lat, lon, telemetry_ts)
  fixes per vehicle in memory, rejecting implausible jumps (> 140 km/h).
"""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Optional

DEFAULT_BUNCH_DISTANCE_M = 300.0
MIN_DT_SECONDS = 5.0
MAX_DT_SECONDS = 600.0
MAX_SPEED_KMH = 140.0
EMA_ALPHA = 0.5

_prev_fix: dict[str, tuple[float, float, float]] = {}  # vno -> (lat, lon, epoch_s)
_ema_speed: dict[str, float] = {}  # vno -> smoothed km/h


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * 6371000.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def _parse_epoch_s(ts_val: Any) -> Optional[float]:
    if not ts_val:
        return None
    try:
        dt = datetime.fromisoformat(str(ts_val).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def classify_speed(speed_kmh: Optional[float], is_halted: bool = False) -> str:
    if is_halted:
        return "halted"
    if speed_kmh is None:
        return "unknown"
    if speed_kmh < 10.0:
        return "heavy_congestion"
    if speed_kmh < 20.0:
        return "slow"
    return "free_flow"


def compute_bus_bunching(
    vehicles: list[dict[str, Any]],
    max_bunch_distance_m: float = DEFAULT_BUNCH_DISTANCE_M,
    include_stale: bool = False,
) -> dict[str, Any]:
    by_route: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for v in vehicles:
        if not include_stale and v.get("freshness") == "stale":
            continue
        rid = v.get("subscribed_route_id")
        lat, lon = v.get("latitude"), v.get("longitude")
        if not rid or lat is None or lon is None or lat == 0 or lon == 0:
            continue
        by_route[str(rid)].append(v)

    route_rows: list[dict[str, Any]] = []
    total_pairs = 0
    for rid, r_vs in by_route.items():
        if len(r_vs) < 2:
            continue
        gaps: list[float] = []
        bunched_pairs: list[dict[str, Any]] = []
        bunched_vnos: set[str] = set()
        for i in range(len(r_vs)):
            v1 = r_vs[i]
            lat1, lon1 = float(v1["latitude"]), float(v1["longitude"])
            for j in range(i + 1, len(r_vs)):
                v2 = r_vs[j]
                d = haversine_m(lat1, lon1, float(v2["latitude"]), float(v2["longitude"]))
                gaps.append(d)
                if d <= max_bunch_distance_m:
                    vno1 = str(v1.get("vehicle_number") or "")
                    vno2 = str(v2.get("vehicle_number") or "")
                    bunched_vnos.add(vno1)
                    bunched_vnos.add(vno2)
                    bunched_pairs.append({
                        "v1": vno1,
                        "v2": vno2,
                        "distance_m": round(d, 1),
                    })
        if not bunched_pairs:
            continue
        gaps.sort()
        total_pairs += len(bunched_pairs)
        route_rows.append({
            "route_id": rid,
            "active_vehicles": len(r_vs),
            "bunching_pair_count": len(bunched_pairs),
            "bunched_vehicle_count": len(bunched_vnos),
            "min_gap_m": round(gaps[0], 1),
            "median_gap_m": round(gaps[len(gaps) // 2], 1),
            "sample_pairs": sorted(bunched_pairs, key=lambda p: p["distance_m"])[:5],
        })

    route_rows.sort(key=lambda r: (-r["bunching_pair_count"], r["min_gap_m"]))
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "threshold_distance_m": max_bunch_distance_m,
        "routes_with_bunching": len(route_rows),
        "total_bunching_pairs": total_pairs,
        "routes": route_rows,
        "disclosure": "Proximity-based bunching (<= threshold m on same subscribed_route_id). Vehicles near depots/terminals may appear bunched.",
    }


def update_and_compute_speeds(vehicles: list[dict[str, Any]]) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    class_counts: dict[str, int] = defaultdict(int)
    route_speeds: dict[str, list[float]] = defaultdict(list)

    for v in vehicles:
        vno = str(v.get("vehicle_number") or "")
        lat, lon = v.get("latitude"), v.get("longitude")
        ep = _parse_epoch_s(v.get("telemetry_timestamp"))
        if not vno or lat is None or lon is None or lat == 0 or lon == 0 or ep is None:
            continue
        lat_f, lon_f = float(lat), float(lon)
        is_halted = bool(v.get("is_halted"))

        prev = _prev_fix.get(vno)
        if prev is not None:
            plat, plon, pep = prev
            dt_s = ep - pep
            if MIN_DT_SECONDS <= dt_s <= MAX_DT_SECONDS:
                dist_km = haversine_m(plat, plon, lat_f, lon_f) / 1000.0
                spd = dist_km / (dt_s / 3600.0)
                if 0.0 <= spd <= MAX_SPEED_KMH:
                    if vno in _ema_speed:
                        _ema_speed[vno] = EMA_ALPHA * spd + (1.0 - EMA_ALPHA) * _ema_speed[vno]
                    else:
                        _ema_speed[vno] = spd
            if ep > pep:
                _prev_fix[vno] = (lat_f, lon_f, ep)
        else:
            _prev_fix[vno] = (lat_f, lon_f, ep)

        spd_val = round(_ema_speed[vno], 1) if vno in _ema_speed else None
        cls = classify_speed(spd_val, is_halted=is_halted)
        class_counts[cls] += 1
        rid = str(v.get("subscribed_route_id") or "")
        if spd_val is not None and rid:
            route_speeds[rid].append(spd_val)

        rows.append({
            "vehicle_number": vno,
            "route_id": rid,
            "latitude": lat_f,
            "longitude": lon_f,
            "speed_kmh": spd_val,
            "congestion_class": cls,
            "is_halted": is_halted,
        })

    slowest_routes = sorted(
        [
            {
                "route_id": rid,
                "sample_vehicles": len(spds),
                "avg_speed_kmh": round(sum(spds) / len(spds), 1),
            }
            for rid, spds in route_speeds.items()
            if len(spds) >= 2
        ],
        key=lambda r: r["avg_speed_kmh"],
    )[:15]

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "tracked_vehicles": len(rows),
        "vehicles_with_speed": sum(1 for r in rows if r["speed_kmh"] is not None),
        "congestion_thresholds_kmh": {
            "heavy_congestion": "< 10",
            "slow": "10 - 20",
            "free_flow": ">= 20",
        },
        "class_distribution": dict(class_counts),
        "slowest_routes": slowest_routes,
        "vehicles": rows,
        "disclosure": "EMA-smoothed speed estimated from consecutive GPS fixes in memory (warms up after 2+ fixes per vehicle).",
    }

