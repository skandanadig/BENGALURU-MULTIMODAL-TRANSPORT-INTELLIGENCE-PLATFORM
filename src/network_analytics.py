"""Stage 1: BMTC Route Aggregation & Coverage Intelligence.

Computes route-level live operational metrics and rankings from the existing
configured route list, live vehicle observations, and crowding observations.

Clearly distinguishes configured routes, routes with observations, routes with
fresh observations, and routes with no current observations (never treating zero
observations as operationally inactive).
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Optional


def compute_route_aggregations(
    configured_routes: list[str],
    vehicles: list[dict[str, Any]],
    crowding_by_vno: dict[str, dict[str, Any]],
    route_names: Optional[dict[str, str]] = None,
) -> dict[str, Any]:
    names = route_names or {}
    by_route: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for v in vehicles:
        rid = v.get("subscribed_route_id")
        if rid:
            by_route[str(rid)].append(v)

    all_ids = list(dict.fromkeys([str(r) for r in configured_routes] + list(by_route.keys())))
    rows: list[dict[str, Any]] = []

    for rid in all_ids:
        r_vs = by_route.get(rid, [])
        fresh = delayed = stale = no_gps = 0
        seats = standing = over = unknown = 0
        latest_ts: Optional[str] = None

        for v in r_vs:
            lat, lon = v.get("latitude"), v.get("longitude")
            if lat is None or lon is None or lat == 0 or lon == 0:
                no_gps += 1
            f = str(v.get("freshness") or "unknown").lower()
            if f == "fresh":
                fresh += 1
            elif f == "delayed":
                delayed += 1
            elif f == "stale":
                stale += 1

            vno = str(v.get("vehicle_number") or "")
            c_info = crowding_by_vno.get(vno) or {}
            c_status = str(c_info.get("crowding_status") or v.get("crowding_status") or "unknown").lower()
            if c_status == "seats_available":
                seats += 1
            elif c_status == "standing_only":
                standing += 1
            elif c_status == "overcrowded":
                over += 1
            else:
                unknown += 1

            tts = v.get("telemetry_timestamp")
            if tts and (latest_ts is None or str(tts) > latest_ts):
                latest_ts = str(tts)

        active = len(r_vs)
        known = seats + standing + over
        unknown_share = round(unknown / active, 4) if active > 0 else None
        fresh_share = round(fresh / active, 4) if active > 0 else None

        rows.append({
            "route_id": rid,
            "route_name": names.get(rid, rid),
            "configured": rid in set(configured_routes),
            "active_vehicles": active,
            "fresh_gps": fresh,
            "delayed_gps": delayed,
            "stale_gps": stale,
            "no_usable_gps": no_gps,
            "known_crowding": known,
            "unknown_crowding": unknown,
            "seats_available": seats,
            "standing_only": standing,
            "overcrowded": over,
            "unknown_crowding_share": unknown_share,
            "fresh_gps_share": fresh_share,
            "latest_observation_at": latest_ts,
        })

    observed = [r for r in rows if r["active_vehicles"] > 0]
    with_fresh = [r for r in rows if r["fresh_gps"] > 0]
    zero_obs = [r for r in rows if r["active_vehicles"] == 0]

    rankings = {
        "highest_observed_vehicles": sorted(observed, key=lambda r: (-r["active_vehicles"], r["route_id"]))[:10],
        "most_fresh_vehicles": sorted(with_fresh, key=lambda r: (-r["fresh_gps"], r["route_id"]))[:10],
        "highest_overcrowding_count": sorted(
            [r for r in observed if r["overcrowded"] > 0],
            key=lambda r: (-r["overcrowded"], -r["active_vehicles"], r["route_id"]),
        )[:10],
        "largest_unknown_crowding_share": sorted(
            [r for r in observed if r["active_vehicles"] >= 3],
            key=lambda r: (-(r["unknown_crowding_share"] or 0.0), -r["active_vehicles"], r["route_id"]),
        )[:10],
        "poorest_gps_freshness": sorted(
            [r for r in observed if r["active_vehicles"] >= 3],
            key=lambda r: ((r["fresh_gps_share"] or 0.0), -r["active_vehicles"], r["route_id"]),
        )[:10],
        "no_current_observations": zero_obs,
    }

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "summary": {
            "configured_routes": len(configured_routes),
            "total_routes_evaluated": len(all_ids),
            "routes_with_observations": len(observed),
            "routes_with_fresh_observations": len(with_fresh),
            "routes_with_no_observations": len(zero_obs),
            "total_active_vehicles": sum(r["active_vehicles"] for r in rows),
        },
        "rankings": rankings,
        "routes": sorted(rows, key=lambda r: (-r["active_vehicles"], r["route_id"])),
        "disclosure": "Zero observed vehicles means no current collector telemetry, not that the route is operationally inactive.",
    }


_metro_prox_cache: Optional[list[dict[str, Any]]] = None


def _build_metro_proximity_index() -> list[dict[str, Any]]:
    """Precompute distinct BMTC stops & routes within 300 m and 500 m of each Metro station."""
    import math
    import pandas as pd
    from config import PROCESSED_DIR

    global _metro_prox_cache
    if _metro_prox_cache is not None:
        return _metro_prox_cache

    m_path = PROCESSED_DIR / "metro" / "metro_stations.parquet"
    s_path = PROCESSED_DIR / "stops.parquet"
    rs_path = PROCESSED_DIR / "route_stops.parquet"
    if not (m_path.exists() and s_path.exists() and rs_path.exists()):
        return []

    mdf = pd.read_parquet(m_path)
    sdf = pd.read_parquet(s_path, columns=["stop_id", "stop_name", "stop_lat", "stop_lon"])
    rsdf = pd.read_parquet(rs_path, columns=["route_id", "stop_id"])

    stop_to_routes: dict[str, set[str]] = defaultdict(set)
    for r in rsdf.itertuples(index=False):
        stop_to_routes[str(r.stop_id)].add(str(r.route_id))

    stops_list = [
        (str(r.stop_id), str(r.stop_name), float(r.stop_lat), float(r.stop_lon))
        for r in sdf.dropna(subset=["stop_lat", "stop_lon"]).itertuples(index=False)
    ]

    def _hav_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        p1, p2 = math.radians(lat1), math.radians(lat2)
        dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
        a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
        return 2.0 * 6371000.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))

    lat_col = "station_lat" if "station_lat" in mdf.columns else "stop_lat"
    lon_col = "station_lon" if "station_lon" in mdf.columns else "stop_lon"
    id_col = "station_id" if "station_id" in mdf.columns else "stop_id"
    name_col = "station_name" if "station_name" in mdf.columns else "stop_name"

    index: list[dict[str, Any]] = []
    for row in mdf.to_dict("records"):
        slat, slon = row.get(lat_col), row.get(lon_col)
        if slat is None or slon is None or math.isnan(float(slat)) or math.isnan(float(slon)):
            continue
        slat, slon = float(slat), float(slon)
        s300, s500 = set(), set()
        r300, r500 = set(), set()
        for b_id, _b_name, b_lat, b_lon in stops_list:
            if abs(b_lat - slat) > 0.006 or abs(b_lon - slon) > 0.006:
                continue
            d = _hav_m(slat, slon, b_lat, b_lon)
            if d <= 500.0:
                s500.add(b_id)
                r500.update(stop_to_routes.get(b_id, set()))
                if d <= 300.0:
                    s300.add(b_id)
                    r300.update(stop_to_routes.get(b_id, set()))

        index.append({
            "station_id": str(row.get(id_col)),
            "station_name": str(row.get(name_col)),
            "lat": slat,
            "lon": slon,
            "bmtc_stops_300m": len(s300),
            "bmtc_stops_500m": len(s500),
            "distinct_routes_300m": len(r300),
            "distinct_routes_500m": len(r500),
            "_route_ids_500m": r500,
        })

    _metro_prox_cache = index
    return index


def compute_metro_connectivity(
    vehicles: list[dict[str, Any]],
    crowding_by_vno: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    index = _build_metro_proximity_index()
    by_route: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for v in vehicles:
        rid = v.get("subscribed_route_id")
        if rid:
            by_route[str(rid)].append(v)

    stations: list[dict[str, Any]] = []
    for st in index:
        rids = st["_route_ids_500m"]
        obs_vs: list[dict[str, Any]] = []
        for rid in rids:
            obs_vs.extend(by_route.get(rid, []))

        seats = standing = over = unknown = 0
        for v in obs_vs:
            vno = str(v.get("vehicle_number") or "")
            cs = str((crowding_by_vno.get(vno) or {}).get("crowding_status") or v.get("crowding_status") or "unknown").lower()
            if cs == "seats_available":
                seats += 1
            elif cs == "standing_only":
                standing += 1
            elif cs == "overcrowded":
                over += 1
            else:
                unknown += 1

        stations.append({
            "station_id": st["station_id"],
            "station_name": st["station_name"],
            "lat": st["lat"],
            "lon": st["lon"],
            "bmtc_stops_300m": st["bmtc_stops_300m"],
            "bmtc_stops_500m": st["bmtc_stops_500m"],
            "distinct_routes_300m": st["distinct_routes_300m"],
            "distinct_routes_500m": st["distinct_routes_500m"],
            "observed_vehicles_500m": len(obs_vs),
            "crowding_500m": {
                "seats_available": seats,
                "standing_only": standing,
                "overcrowded": over,
                "unknown": unknown,
            },
        })

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "station_count": len(stations),
        "rankings": {
            "most_connecting_routes_500m": sorted(stations, key=lambda s: (-s["distinct_routes_500m"], s["station_id"]))[:10],
            "most_observed_vehicles_500m": sorted(stations, key=lambda s: (-s["observed_vehicles_500m"], s["station_id"]))[:10],
            "weakest_connectivity_500m": sorted(stations, key=lambda s: (s["distinct_routes_500m"], s["station_id"]))[:10],
            "most_overcrowded_nearby": sorted(
                [s for s in stations if s["crowding_500m"]["overcrowded"] > 0],
                key=lambda s: (-s["crowding_500m"]["overcrowded"], s["station_id"]),
            )[:10],
        },
        "stations": sorted(stations, key=lambda s: (-s["distinct_routes_500m"], s["station_id"])),
        "disclosure": "Proximity-based straight-line connectivity (300m/500m), not verified pedestrian access or guaranteed frequency.",
    }


def compute_shared_corridors(
    configured_routes: list[str],
    vehicles: list[dict[str, Any]],
    top_n: int = 25,
) -> dict[str, Any]:
    """Stage 3: Identify consecutive stop-pairs shared by >= 2 configured BMTC routes."""
    import pandas as pd
    from config import PROCESSED_DIR

    rs_path = PROCESSED_DIR / "route_stops.parquet"
    if not rs_path.exists():
        return {"corridors": [], "disclosure": "route_stops.parquet not found."}

    cfg_set = {str(r) for r in configured_routes}
    rs = pd.read_parquet(
        rs_path,
        columns=["route_id", "stop_sequence", "stop_id", "stop_name", "stop_lat", "stop_lon"],
    )
    rs = rs[rs["route_id"].astype(str).isin(cfg_set)].sort_values(["route_id", "stop_sequence"])

    seg_routes: dict[tuple[str, str], set[str]] = defaultdict(set)
    seg_meta: dict[tuple[str, str], dict[str, Any]] = {}
    prev_rid = None
    prev_row = None
    for row in rs.itertuples(index=False):
        rid = str(row.route_id)
        if rid == prev_rid and prev_row is not None:
            key = (str(prev_row.stop_id), str(row.stop_id))
            seg_routes[key].add(rid)
            if key not in seg_meta:
                seg_meta[key] = {
                    "from_stop_id": key[0],
                    "from_stop_name": str(prev_row.stop_name),
                    "to_stop_id": key[1],
                    "to_stop_name": str(row.stop_name),
                }
        prev_rid = rid
        prev_row = row

    by_route_cnt: dict[str, int] = defaultdict(int)
    for v in vehicles:
        rid = v.get("subscribed_route_id")
        if rid:
            by_route_cnt[str(rid)] += 1

    corridors = []
    for key, rids in seg_routes.items():
        if len(rids) < 2:
            continue
        obs_cnt = sum(by_route_cnt.get(r, 0) for r in rids)
        corridors.append({
            **seg_meta[key],
            "shared_route_count": len(rids),
            "observed_vehicle_count": obs_cnt,
            "route_ids": sorted(rids)[:10],
        })

    corridors.sort(key=lambda c: (-c["shared_route_count"], -c["observed_vehicle_count"]))
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_shared_segments": len(corridors),
        "corridors": corridors[:top_n],
        "disclosure": "Derived from shared consecutive stop IDs across configured routes; no official corridor names inferred.",
    }


_hist_summary_cache: Optional[dict[str, Any]] = None


def compute_historical_summary(force_refresh: bool = False) -> dict[str, Any]:
    """Stage 4: Cached descriptive analytics from cleaned historical Parquet datasets."""
    import pandas as pd
    from config import PROCESSED_DIR

    global _hist_summary_cache
    if _hist_summary_cache is not None and not force_refresh:
        return _hist_summary_cache

    gps_p = PROCESSED_DIR / "historical_clean" / "gps_clean.parquet"
    crd_p = PROCESSED_DIR / "historical_clean" / "crowding_clean.parquet"
    if not gps_p.exists():
        return {"status": "unavailable", "reason": "Run src/historical_data_pipeline.py first."}

    gdf = pd.read_parquet(gps_p, columns=["date_ist", "hour_ist", "is_weekend", "vehicle_number", "subscribed_route_id"])
    hourly_gps = (
        gdf.groupby("hour_ist")
        .agg(
            observations=("vehicle_number", "count"),
            unique_vehicles=("vehicle_number", "nunique"),
            unique_routes=("subscribed_route_id", "nunique"),
        )
        .reset_index()
        .to_dict("records")
    )
    daily_gps = (
        gdf.groupby("date_ist")
        .agg(observations=("vehicle_number", "count"), unique_vehicles=("vehicle_number", "nunique"))
        .reset_index()
        .to_dict("records")
    )
    present_hours = sorted(int(h) for h in gdf["hour_ist"].unique())
    missing_hours = [h for h in range(24) if h not in present_hours]

    crowding_dist: dict[str, int] = {}
    if crd_p.exists():
        cdf = pd.read_parquet(crd_p, columns=["crowding_status", "hour_ist"])
        crowding_dist = {str(k): int(v) for k, v in cdf["crowding_status"].value_counts(dropna=False).items()}

    _hist_summary_cache = {
        "status": "ok",
        "total_clean_gps_rows": int(len(gdf)),
        "unique_vehicles": int(gdf["vehicle_number"].nunique()),
        "unique_routes": int(gdf["subscribed_route_id"].nunique()),
        "weekday_rows": int((~gdf["is_weekend"]).sum()),
        "weekend_rows": int(gdf["is_weekend"].sum()),
        "ist_hours_present": present_hours,
        "ist_hours_missing": missing_hours,
        "hourly_gps": hourly_gps,
        "daily_gps": daily_gps,
        "crowding_distribution": crowding_dist,
        "disclosure": "Descriptive summary of cleaned historical collection only. Missing hours/weekends are not interpolated.",
    }
    return _hist_summary_cache

