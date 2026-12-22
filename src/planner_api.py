"""Phase 5 Stage 3: FastAPI router for the Multimodal Bengaluru Journey Planner.

Exposes:
- GET /api/planner/metadata
- GET /api/planner/search
- GET /api/planner/route

Lazily builds and caches the in-memory `MultimodalGraph` singleton so it is
never reconstructed per request. All durations and walk connections are clearly
labelled as estimates/approximations.
"""
from __future__ import annotations

import threading
from datetime import datetime
from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Query

from journey_planner import MultimodalGraph

router = APIRouter(prefix="/api/planner", tags=["planner"])

_graph_lock = threading.Lock()
_graph_instance: Optional[MultimodalGraph] = None


def get_graph() -> MultimodalGraph:
    global _graph_instance
    if _graph_instance is None:
        with _graph_lock:
            if _graph_instance is None:
                _graph_instance = MultimodalGraph().build()
    return _graph_instance


@router.get("/metadata")
def planner_metadata() -> dict[str, Any]:
    g = get_graph()
    return {
        "status": "ok",
        "graph_stats": g.stats,
        "config": g.config,
        "monitored_bmtc_routes": len(g.monitored_bmtc_routes),
        "disclosures": [
            "BMTC travel times are static estimates based on configured average speed (no live bus ETAs).",
            "Metro waiting times are derived from official BMRCL published frequency bands, not exact departures.",
            "Pink Line timetable is unavailable and excluded from schedule-based routing.",
            "Walking transfers are approximate straight-line proximity links (<= 500 m with detour factor).",
        ],
    }


@router.get("/search")
def planner_search(
    q: str = Query(..., min_length=2, description="Stop or station name query"),
    limit: int = Query(15, ge=1, le=50),
    mode: str = Query("ALL", description="ALL, BMTC, or METRO"),
) -> dict[str, Any]:
    mode_u = mode.upper()
    if mode_u not in {"ALL", "BMTC", "METRO"}:
        raise HTTPException(status_code=400, detail="mode must be ALL, BMTC, or METRO")

    g = get_graph()
    ql = q.strip().lower()
    matches: list[dict[str, Any]] = []
    for (m, nid), info in g.nodes.items():
        if mode_u != "ALL" and m != mode_u:
            continue
        name = str(info.get("name") or "")
        if ql in name.lower() or ql == nid.lower():
            score = 0 if name.lower().startswith(ql) else 1
            matches.append((score, 0 if m == "METRO" else 1, name.lower(), info))

    matches.sort(key=lambda x: (x[0], x[1], x[2]))
    results = [item[3] for item in matches[:limit]]
    return {"query": q, "count": len(results), "results": results}


@router.get("/route")
def planner_route(
    origin_mode: str = Query(..., description="BMTC or METRO"),
    origin_id: str = Query(..., description="Origin stop_id or station_id"),
    dest_mode: str = Query(..., description="BMTC or METRO"),
    dest_id: str = Query(..., description="Destination stop_id or station_id"),
    at_time: Optional[str] = Query(None, description="Optional ISO-8601 departure timestamp"),
) -> dict[str, Any]:
    om, dm = origin_mode.upper(), dest_mode.upper()
    if om not in {"BMTC", "METRO"} or dm not in {"BMTC", "METRO"}:
        raise HTTPException(status_code=400, detail="origin_mode and dest_mode must be BMTC or METRO")

    origin = (om, origin_id.strip())
    dest = (dm, dest_id.strip())

    g = get_graph()
    if origin not in g.nodes:
        raise HTTPException(status_code=404, detail=f"Origin not found: {om}:{origin_id}")
    if dest not in g.nodes:
        raise HTTPException(status_code=404, detail=f"Destination not found: {dm}:{dest_id}")

    parsed_dt: Optional[datetime] = None
    if at_time:
        try:
            parsed_dt = datetime.fromisoformat(at_time.replace("Z", "+00:00"))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid at_time ISO-8601 format: {exc}")

    if origin == dest:
        return {
            "status": "same_origin_destination",
            "origin": g.nodes[origin],
            "destination": g.nodes[dest],
            "alternatives": [],
        }

    alts = g.plan_journeys(origin, dest, at_dt=parsed_dt)
    return {
        "status": "ok" if alts else "unreachable",
        "origin": g.nodes[origin],
        "destination": g.nodes[dest],
        "departure_time": parsed_dt.isoformat() if parsed_dt else None,
        "count": len(alts),
        "alternatives": alts,
    }

