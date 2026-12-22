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

