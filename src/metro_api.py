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
