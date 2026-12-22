"""Read-only FastAPI router for static Namma Metro datasets.

Source: Vonter/bmrcl-gtfs (commit b5c5a69, ODbL-1.0).
NOTE: Unofficial community GTFS feed; no live train tracking or arrivals.
"""
import json
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from fastapi import APIRouter, HTTPException, Query

from config import PROCESSED_DIR

METRO_DIR = PROCESSED_DIR / "metro"
router = APIRouter(prefix="/api/metro", tags=["Namma Metro (Static)"])

_CACHE: dict[str, Any] = {}


def _clean(val: Any) -> Any:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    if hasattr(val, "item"):
        return val.item()
    return val


def _load_parquet(name: str) -> pd.DataFrame:
    if name in _CACHE:
        return _CACHE[name]
    path = METRO_DIR / f"{name}.parquet"
    if not path.exists():
        return pd.DataFrame()
    df = pd.read_parquet(path)
    _CACHE[name] = df
    return df


def _load_metadata() -> dict[str, Any]:
    if "metadata" in _CACHE:
        return _CACHE["metadata"]
    path = METRO_DIR / "metro_metadata.json"
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    _CACHE["metadata"] = data
    return data


@router.get("/lines")
def list_metro_lines() -> dict[str, Any]:
    df = _load_parquet("metro_lines")
    if df.empty:
        return {"count": 0, "lines": [], "source": _load_metadata().get("source_repo")}
    lines = []
    for _, r in df.iterrows():
        lines.append({
            "line_id": _clean(r.get("route_id")),
            "name": _clean(r.get("route_short_name")),
            "long_name": _clean(r.get("route_long_name")),
            "description": _clean(r.get("route_desc")),
            "color": f"#{r.get('route_color')}" if _clean(r.get("route_color")) else None,
            "agency_id": _clean(r.get("agency_id")),
            "licence": _clean(r.get("licence")),
            "source_commit": _clean(r.get("source_commit")),
        })
    return {"count": len(lines), "lines": lines}


@router.get("/stations")
def list_metro_stations(line_id: Optional[str] = Query(default=None, description="Optional line filter (e.g. PURPLE)")) -> dict[str, Any]:
    st_df = _load_parquet("metro_stations")
    if st_df.empty:
        return {"count": 0, "stations": []}

    ls_df = _load_parquet("metro_line_stations")
    ic_df = _load_parquet("metro_interchanges")
    ic_ids = set(ic_df["station_id"].tolist()) if not ic_df.empty else set()

    st_lines_map: dict[str, list[str]] = {}
    if not ls_df.empty:
        st_lines_map = (
            ls_df.groupby("station_id")["route_id"]
            .apply(lambda s: sorted(set(s.astype(str))))
            .to_dict()
        )

    if line_id:
        target = line_id.upper()
        allowed = {sid for sid, lns in st_lines_map.items() if target in lns}
        if not allowed:
            lines_df = _load_parquet("metro_lines")
            known_lines = set(lines_df["route_id"].astype(str)) if not lines_df.empty else set()
            if target not in known_lines:
                raise HTTPException(status_code=404, detail=f"Metro line '{line_id}' not found")
        st_df = st_df[st_df["stop_id"].isin(allowed)]

    stations = []
    for _, r in st_df.iterrows():
        sid = _clean(r.get("stop_id"))
        stations.append({
            "station_id": sid,
            "name": _clean(r.get("stop_name")),
            "latitude": _clean(r.get("stop_lat")),
            "longitude": _clean(r.get("stop_lon")),
            "lines": st_lines_map.get(sid, []),
            "is_interchange": sid in ic_ids,
            "wheelchair_boarding": _clean(r.get("wheelchair_boarding")),
        })
    return {"count": len(stations), "line_filter": line_id.upper() if line_id else None, "stations": stations}


@router.get("/lines/{line_id}")
def get_metro_line(line_id: str) -> dict[str, Any]:
    target = line_id.upper()
    lines_df = _load_parquet("metro_lines")
    if lines_df.empty:
        raise HTTPException(status_code=404, detail="Metro lines dataset unavailable")
    match = lines_df[lines_df["route_id"] == target]
    if match.empty:
        raise HTTPException(status_code=404, detail=f"Metro line '{line_id}' not found")

    lr = match.iloc[0]
    ls_df = _load_parquet("metro_line_stations")
    st_df = _load_parquet("metro_stations")
    sh_df = _load_parquet("metro_shapes")
    st_map = st_df.set_index("stop_id").to_dict("index") if not st_df.empty else {}

    directions = []
    if not ls_df.empty:
        sub = ls_df[ls_df["route_id"] == target]
        for did, grp in sub.groupby("direction_id"):
            grp = grp.sort_values("station_sequence")
            shape_id = _clean(grp.iloc[0].get("shape_id"))
            headsign = _clean(grp.iloc[0].get("trip_headsign"))
            seq_stations = []
            for _, sr in grp.iterrows():
                sid = _clean(sr.get("station_id"))
                info = st_map.get(sid, {})
                seq_stations.append({
                    "sequence": int(sr["station_sequence"]),
                    "station_id": sid,
                    "name": _clean(info.get("stop_name")),
                    "latitude": _clean(info.get("stop_lat")),
                    "longitude": _clean(info.get("stop_lon")),
                })
            coords = []
            if shape_id and not sh_df.empty:
                sh_sub = sh_df[sh_df["shape_id"] == shape_id].sort_values("shape_pt_sequence")
                coords = [[float(r["shape_pt_lat"]), float(r["shape_pt_lon"])] for _, r in sh_sub.iterrows()]
            directions.append({
                "direction_id": _clean(did),
                "headsign": headsign,
                "shape_id": shape_id,
                "station_count": len(seq_stations),
                "stations": seq_stations,
                "shape_coords": coords,
            })

    return {
        "line_id": target,
        "name": _clean(lr.get("route_short_name")),
        "long_name": _clean(lr.get("route_long_name")),
        "color": f"#{lr.get('route_color')}" if _clean(lr.get("route_color")) else None,
        "directions": directions,
    }


@router.get("/interchanges")
def list_metro_interchanges() -> dict[str, Any]:
    ic_df = _load_parquet("metro_interchanges")
    st_df = _load_parquet("metro_stations")
    st_map = st_df.set_index("stop_id").to_dict("index") if not st_df.empty else {}
    items = []
    for _, r in ic_df.iterrows():
        sid = _clean(r.get("station_id"))
        info = st_map.get(sid, {})
        items.append({
            "station_id": sid,
            "name": _clean(r.get("station_name")),
            "lines": str(r.get("lines", "")).split(",") if _clean(r.get("lines")) else [],
            "line_count": int(r.get("line_count", 0)),
            "latitude": _clean(info.get("stop_lat")),
            "longitude": _clean(info.get("stop_lon")),
        })
    return {"count": len(items), "interchanges": items}


@router.get("/network")
def get_metro_network() -> dict[str, Any]:
    lines_resp = list_metro_lines()
    stations_resp = list_metro_stations(line_id=None)
    interchanges_resp = list_metro_interchanges()
    ls_df = _load_parquet("metro_line_stations")
    sh_df = _load_parquet("metro_shapes")

    # One canonical shape polyline per line (direction_id == '0' or first available)
    shapes: list[dict[str, Any]] = []
    if not ls_df.empty and not sh_df.empty:
        for line in lines_resp["lines"]:
            lid = line["line_id"]
            sub = ls_df[ls_df["route_id"] == lid]
            if sub.empty:
                continue
            d0 = sub[sub["direction_id"] == "0"]
            use = d0 if not d0.empty else sub
            shape_id = _clean(use.iloc[0].get("shape_id"))
            if not shape_id:
                continue
            sh_sub = sh_df[sh_df["shape_id"] == shape_id].sort_values("shape_pt_sequence")
            coords = [[float(r["shape_pt_lat"]), float(r["shape_pt_lon"])] for _, r in sh_sub.iterrows()]
            shapes.append({
                "line_id": lid,
                "name": line["name"],
                "color": line["color"],
                "shape_id": shape_id,
                "coords": coords,
            })

    meta = _load_metadata()
    return {
        "source_repo": meta.get("source_repo"),
        "source_commit": meta.get("source_commit"),
        "licence": meta.get("licence"),
        "lines": lines_resp["lines"],
        "stations": stations_resp["stations"],
        "interchanges": interchanges_resp["interchanges"],
        "shapes": shapes,
    }


def _load_timetable_df() -> pd.DataFrame:
    if "official_timetable" in _CACHE:
        return _CACHE["official_timetable"]
    path = METRO_DIR / "official_timetable" / "metro_timetable.parquet"
    if not path.exists():
        return pd.DataFrame()
    df = pd.read_parquet(path)
    _CACHE["official_timetable"] = df
    return df


def _load_timetable_meta() -> dict[str, Any]:
    if "official_timetable_meta" in _CACHE:
        return _CACHE["official_timetable_meta"]
    path = METRO_DIR / "official_timetable" / "metro_timetable_metadata.json"
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    _CACHE["official_timetable_meta"] = data
    return data


@router.get("/timetable/metadata")
def get_metro_timetable_metadata() -> dict[str, Any]:
    df = _load_timetable_df()
    meta = _load_timetable_meta()
    if df.empty:
        return {"available": False, "detail": "Official Metro timetable dataset unavailable", **meta}
    return {
        "available": True,
        "available_lines": sorted(df["line_id"].dropna().unique().tolist()),
        "unavailable_lines": ["PINK"],
        "service_day_coverage": df["service_day"].value_counts().to_dict(),
        "record_type_counts": df["record_type"].value_counts().to_dict(),
        **meta,
    }


@router.get("/timetable")
def get_metro_timetable(
    line_id: Optional[str] = Query(default=None, description="PURPLE, GREEN, or YELLOW (PINK unavailable)"),
    service_day: Optional[str] = Query(default=None, description="MONDAY, TUESDAY_FRIDAY, SATURDAY, or SUNDAY"),
    record_type: Optional[str] = Query(default=None, description="frequency_band, short_loop_departure, or peak_frequency_band"),
) -> dict[str, Any]:
    df = _load_timetable_df()
    if df.empty:
        raise HTTPException(status_code=503, detail="Official Metro timetable dataset is unavailable")

    if line_id:
        lid = line_id.upper()
        if lid == "PINK":
            raise HTTPException(
                status_code=404,
                detail="Official timetable for PINK Line is not yet available (deferred; no data invented).",
            )
        valid_lines = set(df["line_id"].dropna().unique())
        if lid not in valid_lines:
            raise HTTPException(status_code=400, detail=f"Invalid line_id '{line_id}'. Available: {sorted(valid_lines)}")
        df = df[df["line_id"] == lid]

    if service_day:
        sd = service_day.upper()
        valid_days = set(df["service_day"].dropna().unique()) if line_id is None else {"MONDAY", "TUESDAY_FRIDAY", "SATURDAY", "SUNDAY"}
        if sd not in valid_days:
            raise HTTPException(status_code=400, detail=f"Invalid service_day '{service_day}'. Available: {sorted(valid_days)}")
        df = df[df["service_day"] == sd]

    if record_type:
        rt = record_type.lower()
        valid_types = {"frequency_band", "short_loop_departure", "peak_frequency_band"}
        if rt not in valid_types:
            raise HTTPException(status_code=400, detail=f"Invalid record_type '{record_type}'. Available: {sorted(valid_types)}")
        df = df[df["record_type"] == rt]

    records = [{k: _clean(v) for k, v in row.items()} for row in df.to_dict("records")]
    return {
        "count": len(records),
        "filters": {
            "line_id": line_id.upper() if line_id else None,
            "service_day": service_day.upper() if service_day else None,
            "record_type": record_type.lower() if record_type else None,
        },
        "source": "official_bmrcl_timetable_images",
        "records": records,
    }


@router.get("/service/current")
def get_metro_service_current() -> dict[str, Any]:
    from metro_schedule_engine import get_current_service_context

    return get_current_service_context()


@router.get("/service/{line_id}")
def get_metro_service_line(line_id: str) -> dict[str, Any]:
    from metro_schedule_engine import get_line_schedule

    lid = line_id.upper()
    if lid == "PINK":
        return get_line_schedule("PINK")
    try:
        return get_line_schedule(lid)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@router.get("/service/{line_id}/schedule")
def get_metro_service_line_at(
    line_id: str,
    at: Optional[str] = Query(default=None, description="Optional ISO-8601 timestamp (e.g. 2026-12-22T09:15:00+05:30)"),
) -> dict[str, Any]:
    from datetime import datetime
    from metro_schedule_engine import get_line_schedule

    parsed_dt = None
    if at:
        try:
            parsed_dt = datetime.fromisoformat(at.replace("Z", "+00:00"))
        except ValueError:
            raise HTTPException(status_code=400, detail=f"Invalid ISO-8601 timestamp: '{at}'")
    try:
        return get_line_schedule(line_id.upper(), at_dt=parsed_dt)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@router.get("/simulated-trains")
def get_simulated_trains(
    at: Optional[str] = Query(default=None, description="Optional ISO-8601 timestamp for deterministic simulation"),
) -> dict[str, Any]:
    from datetime import datetime
    from metro_simulation import DISCLAIMER, simulate_trains

    parsed_dt = None
    if at:
        try:
            parsed_dt = datetime.fromisoformat(at.replace("Z", "+00:00"))
        except ValueError:
            raise HTTPException(status_code=400, detail=f"Invalid ISO-8601 timestamp: '{at}'")
    trains = simulate_trains(at_dt=parsed_dt)
    return {
        "count": len(trains),
        "disclaimer": DISCLAIMER,
        "trains": trains,
    }


@router.get("/simulated-trains/{train_id}")
def get_simulated_train(train_id: str) -> dict[str, Any]:
    from metro_simulation import simulate_trains

    for t in simulate_trains():
        if t["train_id"] == train_id:
            return t
    raise HTTPException(status_code=404, detail=f"Simulated train '{train_id}' is not currently operating")


@router.get("/simulation/metadata")
def get_metro_simulation_metadata() -> dict[str, Any]:
    from metro_simulation import get_simulation_metadata

    return get_simulation_metadata()
