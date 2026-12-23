"""Lightweight FastAPI backend exposing BMTC Parquet telemetry & crowding data.

Localhost only (no PostgreSQL/PostGIS/Redis/Kafka required at this stage).
Run with:
    .venv/bin/uvicorn src.api:app --host 127.0.0.1 --port 8000
"""
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from fastapi import FastAPI, HTTPException

from config import DATA_DIR, PROCESSED_DIR
from live_state import read_live_state

app = FastAPI(
    title="Bengaluru Multimodal Transport Intelligence API",
    version="0.1.0",
    description="Read-only FastAPI backend over BMTC Parquet telemetry, crowding observations, and validation reports.",
)


def _latest_file(pattern: str, root: Path = PROCESSED_DIR) -> Optional[Path]:
    files = sorted(root.glob(pattern))
    return files[-1] if files else None


def _load_latest_report() -> dict[str, Any]:
    path = _latest_file("validation_report_*.json")
    if not path:
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _load_latest_live_df() -> tuple[pd.DataFrame, Optional[Path]]:
    path = _latest_file("live_positions/date=*/live_positions_*.parquet")
    if not path:
        return pd.DataFrame(), None
    return pd.read_parquet(path), path


def _load_latest_crowding_df() -> tuple[pd.DataFrame, Optional[Path]]:
    path = _latest_file("crowding_observations/date=*/crowding_observations_*.parquet")
    if not path:
        return pd.DataFrame(), None
    return pd.read_parquet(path), path


def _freshness_label(received_at: Any, telemetry_ts: Any) -> str:
    if not received_at or not telemetry_ts:
        return "unknown"
    try:
        r = pd.to_datetime(received_at, utc=True)
        t = pd.to_datetime(telemetry_ts, utc=True)
        age_s = (r - t).total_seconds()
        if age_s < 0:
            return "future_skew"
        if age_s <= 60:
            return "fresh"
        if age_s <= 300:
            return "delayed"
        return "stale"
    except Exception:
        return "unknown"


def _clean_val(val: Any) -> Any:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    if hasattr(val, "item"):
        return val.item()
    return val


def _crowding_freshness_label(observed_at: Any) -> str:
    """Evaluate crowding freshness independently against current UTC time."""
    if not observed_at:
        return "unknown"
    try:
        obs = pd.to_datetime(observed_at, utc=True)
        age_s = (datetime.now(timezone.utc) - obs).total_seconds()
        if age_s < 0:
            return "future_skew"
        if age_s <= 60:
            return "fresh"
        if age_s <= 300:
            return "delayed"
        return "stale"
    except Exception:
        return "unknown"


@app.get("/api/health")
def health() -> dict[str, Any]:
    state = read_live_state()
    report = _load_latest_report()
    lc = report.get("socket_lifecycle", {})
    live = report.get("live_telemetry", {})
    crowd = report.get("crowding", {})

    if state:
        meta = state.get("meta", {})
        hb = meta.get("collector_heartbeat_at")
        hb_age_s = None
        if hb:
            try:
                hb_age_s = (datetime.now(timezone.utc) - pd.to_datetime(hb, utc=True)).total_seconds()
            except Exception:
                hb_age_s = None
        collector_status = "live_heartbeat_recent" if (hb_age_s is not None and hb_age_s <= 15) else "stale_heartbeat"
        return {
            "api_status": "ok",
            "collector_process_status": collector_status,
            "data_source": "live_state.json",
            "data_available": True,
            "latest_run_tag": meta.get("run_tag"),
            "collector_heartbeat_at": hb,
            "last_telemetry_timestamp": meta.get("last_telemetry_timestamp"),
            "last_crowding_response_timestamp": meta.get("last_crowding_response_timestamp"),
            "last_successful_checkpoint": lc.get("last_successful_checkpoint"),
            "last_crowding_freshness": _crowding_freshness_label(meta.get("last_crowding_response_timestamp")),
            "active_vehicle_count": len(state.get("vehicles", [])),
            "subscribed_route_count": meta.get("subscribed_route_count", 0),
            "reconnect_count": meta.get("reconnect_count", 0),
            "api_failure_count": meta.get("api_failure_count", 0),
            "out_of_order_rejected": meta.get("out_of_order_rejected", 0),
        }

    return {
        "api_status": "ok",
        "collector_process_status": "unknown_file_based_api",
        "data_source": "parquet_fallback",
        "data_available": bool(report),
        "latest_run_tag": report.get("run_tag"),
        "report_generated_at": report.get("generated_at_utc"),
        "last_telemetry_timestamp": lc.get("last_telemetry_timestamp"),
        "last_crowding_response_timestamp": lc.get("last_crowding_response_timestamp"),
        "last_successful_checkpoint": lc.get("last_successful_checkpoint"),
        "last_crowding_freshness": _crowding_freshness_label(lc.get("last_crowding_response_timestamp")),
        "active_vehicle_count": live.get("unique_vehicles"),
        "subscribed_route_count": lc.get("subscribed_route_count", len(lc.get("resubscribed_routes", []))),
        "reconnect_count": lc.get("reconnects", 0),
        "api_failure_count": crowd.get("batches_failed", 0),
    }


@app.get("/api/vehicles")
def list_vehicles() -> dict[str, Any]:
    state = read_live_state()
    if state and state.get("vehicles"):
        vehicles = []
        for row in state["vehicles"]:
            recv = row.get("received_at")
            tel_ts = row.get("telemetry_timestamp")
            vehicles.append({
                "vehicle_number": row.get("vehicle_number"),
                "latitude": row.get("latitude"),
                "longitude": row.get("longitude"),
                "bearing": row.get("bearing"),
                "eta_seconds": row.get("eta_seconds"),
                "is_halted": row.get("is_halted"),
                "subscribed_route_id": row.get("subscribed_route_id"),
                "route_association_source": row.get("route_association_source", "socket_subscription_only"),
                "next_stop_id": row.get("next_stop_id"),
                "telemetry_timestamp": tel_ts,
                "received_at": recv,
                "freshness": _freshness_label(recv, tel_ts),
            })
        return {"source_file": "data/processed/live_state.json", "count": len(vehicles), "vehicles": vehicles}

    df, path = _load_latest_live_df()
    if df.empty:
        return {"source_file": None, "count": 0, "vehicles": []}

    df = df.sort_values("received_at")
    latest = df.groupby("vehicle_number", as_index=False).last()
    vehicles = []
    for _, row in latest.iterrows():
        recv = _clean_val(row.get("received_at"))
        tel_ts = _clean_val(row.get("telemetry_timestamp"))
        vehicles.append({
            "vehicle_number": _clean_val(row.get("vehicle_number")),
            "latitude": _clean_val(row.get("latitude")),
            "longitude": _clean_val(row.get("longitude")),
            "bearing": _clean_val(row.get("bearing")),
            "eta_seconds": _clean_val(row.get("eta_seconds")),
            "is_halted": _clean_val(row.get("is_halted")),
            "subscribed_route_id": _clean_val(row.get("subscribed_route_id")),
            "next_stop_id": _clean_val(row.get("next_stop_id")),
            "telemetry_timestamp": tel_ts,
            "received_at": recv,
            "freshness": _freshness_label(recv, tel_ts),
        })
    return {
        "source_file": str(path.relative_to(PROCESSED_DIR.parent.parent)) if path else None,
        "count": len(vehicles),
        "vehicles": vehicles,
    }


@app.get("/api/crowding")
def list_crowding() -> dict[str, Any]:
    state = read_live_state()
    if state and state.get("crowding"):
        obs = []
        for row in state["crowding"]:
            obs_at = row.get("observed_at")
            obs.append({
                "vehicle_number": row.get("vehicle_number"),
                "crowding_status": row.get("crowding_status") or "unknown",
                "crowding_status_raw": row.get("crowding_status_raw"),
                "observed_at": obs_at,
                "crowding_freshness": _crowding_freshness_label(obs_at),
                "request_timestamp": row.get("request_timestamp"),
                "response_timestamp": row.get("response_timestamp"),
                "api_status": row.get("api_status"),
                "source": row.get("source"),
            })
        return {"source_file": "data/processed/live_state.json", "count": len(obs), "observations": obs}

    df, path = _load_latest_crowding_df()
    if df.empty:
        return {"source_file": None, "count": 0, "observations": []}

    df = df.sort_values("observed_at")
    latest = df.groupby("vehicle_number", as_index=False).last()
    obs = []
    for _, row in latest.iterrows():
        obs.append({
            "vehicle_number": _clean_val(row.get("vehicle_number")),
            "crowding_status": _clean_val(row.get("crowding_status")),
            "crowding_status_raw": _clean_val(row.get("crowding_status_raw")),
            "observed_at": _clean_val(row.get("observed_at")),
            "crowding_freshness": _crowding_freshness_label(_clean_val(row.get("observed_at"))),
            "request_timestamp": _clean_val(row.get("request_timestamp")),
            "response_timestamp": _clean_val(row.get("response_timestamp")),
            "api_status": _clean_val(row.get("api_status")),
            "source": _clean_val(row.get("source")),
        })
    return {
        "source_file": str(path.relative_to(PROCESSED_DIR.parent.parent)) if path else None,
        "count": len(obs),
        "observations": obs,
    }


@app.get("/api/vehicles/{vehicle_number}")
def get_vehicle(vehicle_number: str) -> dict[str, Any]:
    state = read_live_state()
    if state:
        v_match = next((v for v in state.get("vehicles", []) if v.get("vehicle_number") == vehicle_number), None)
        c_match = next((c for c in state.get("crowding", []) if c.get("vehicle_number") == vehicle_number), None)
        if v_match or c_match:
            latest_pos = None
            if v_match:
                recv = v_match.get("received_at")
                tel_ts = v_match.get("telemetry_timestamp")
                latest_pos = {
                    "latitude": v_match.get("latitude"),
                    "longitude": v_match.get("longitude"),
                    "bearing": v_match.get("bearing"),
                    "eta_seconds": v_match.get("eta_seconds"),
                    "is_halted": v_match.get("is_halted"),
                    "subscribed_route_id": v_match.get("subscribed_route_id"),
                    "route_association_source": v_match.get("route_association_source", "socket_subscription_only"),
                    "next_stop_id": v_match.get("next_stop_id"),
                    "previous_stop_id": v_match.get("previous_stop_id"),
                    "terminal_stop_id": v_match.get("terminal_stop_id"),
                    "telemetry_timestamp": tel_ts,
                    "received_at": recv,
                    "freshness": _freshness_label(recv, tel_ts),
                }
            latest_crowd = None
            if c_match:
                obs_at = c_match.get("observed_at")
                latest_crowd = {
                    "crowding_status": c_match.get("crowding_status") or "unknown",
                    "crowding_status_raw": c_match.get("crowding_status_raw"),
                    "observed_at": obs_at,
                    "crowding_freshness": _crowding_freshness_label(obs_at),
                    "request_timestamp": c_match.get("request_timestamp"),
                    "response_timestamp": c_match.get("response_timestamp"),
                    "api_status": c_match.get("api_status"),
                }
            return {
                "vehicle_number": vehicle_number,
                "data_source": "data/processed/live_state.json",
                "latest_position": latest_pos,
                "latest_crowding": latest_crowd,
            }

    live_df, _ = _load_latest_live_df()
    crowd_df, _ = _load_latest_crowding_df()

    v_live = live_df[live_df["vehicle_number"] == vehicle_number] if not live_df.empty else pd.DataFrame()
    v_crowd = crowd_df[crowd_df["vehicle_number"] == vehicle_number] if not crowd_df.empty else pd.DataFrame()

    if v_live.empty and v_crowd.empty:
        raise HTTPException(status_code=404, detail=f"Vehicle '{vehicle_number}' not found in latest datasets")

    latest_pos = None
    if not v_live.empty:
        row = v_live.sort_values("received_at").iloc[-1]
        recv = _clean_val(row.get("received_at"))
        tel_ts = _clean_val(row.get("telemetry_timestamp"))
        latest_pos = {
            "latitude": _clean_val(row.get("latitude")),
            "longitude": _clean_val(row.get("longitude")),
            "bearing": _clean_val(row.get("bearing")),
            "eta_seconds": _clean_val(row.get("eta_seconds")),
            "is_halted": _clean_val(row.get("is_halted")),
            "subscribed_route_id": _clean_val(row.get("subscribed_route_id")),
            "next_stop_id": _clean_val(row.get("next_stop_id")),
            "previous_stop_id": _clean_val(row.get("previous_stop_id")),
            "terminal_stop_id": _clean_val(row.get("terminal_stop_id")),
            "telemetry_timestamp": tel_ts,
            "received_at": recv,
            "freshness": _freshness_label(recv, tel_ts),
        }

    latest_crowd = None
    if not v_crowd.empty:
        crow = v_crowd.sort_values("observed_at").iloc[-1]
        latest_crowd = {
            "crowding_status": _clean_val(crow.get("crowding_status")),
            "crowding_status_raw": _clean_val(crow.get("crowding_status_raw")),
            "observed_at": _clean_val(crow.get("observed_at")),
            "crowding_freshness": _crowding_freshness_label(_clean_val(crow.get("observed_at"))),
            "request_timestamp": _clean_val(crow.get("request_timestamp")),
            "response_timestamp": _clean_val(crow.get("response_timestamp")),
            "api_status": _clean_val(crow.get("api_status")),
        }

    return {
        "vehicle_number": vehicle_number,
        "latest_position": latest_pos,
        "latest_crowding": latest_crowd,
    }


@app.get("/api/metrics")
def get_metrics() -> dict[str, Any]:
    report = _load_latest_report()
    crowd_df, _ = _load_latest_crowding_df()
    dist = (
        crowd_df["crowding_status"].value_counts().to_dict()
        if not crowd_df.empty and "crowding_status" in crowd_df.columns
        else {}
    )
    return {
        "latest_run_tag": report.get("run_tag"),
        "live_telemetry": report.get("live_telemetry", {}),
        "crowding": report.get("crowding", {}),
        "socket_lifecycle": report.get("socket_lifecycle", {}),
        "crowding_distribution": dist,
        "served_at_utc": datetime.now(timezone.utc).isoformat(),
    }


# Register Namma Metro static read-only router
try:
    from metro_api import router as metro_router

    app.include_router(metro_router)
except Exception as _metro_exc:
    import logging as _logging

    _logging.getLogger(__name__).warning("Metro API router not registered: %s", _metro_exc)

# Register Multimodal Journey Planner router (Phase 5)
try:
    from planner_api import router as planner_router

    app.include_router(planner_router)
except Exception as _planner_exc:
    import logging as _logging

    _logging.getLogger(__name__).warning("Planner API router not registered: %s", _planner_exc)


def _load_configured_route_ids() -> list[str]:
    for fname in ("pilot_300_routes.json", "pilot_100_routes.json", "pilot_40_routes.json"):
        p = DATA_DIR / "config" / fname
        if p.exists():
            try:
                return list(json.loads(p.read_text(encoding="utf-8")).get("routes", []))
            except Exception:
                continue
    return []


@app.get("/api/analytics/routes")
def analytics_routes() -> dict[str, Any]:
    from network_analytics import compute_route_aggregations

    configured = _load_configured_route_ids()
    vehicles = list_vehicles().get("vehicles", [])
    crowding_rows = list_crowding().get("observations", [])
    crowding_by_vno = {
        str(c.get("vehicle_number")): c for c in crowding_rows if c.get("vehicle_number")
    }
    return compute_route_aggregations(configured, vehicles, crowding_by_vno)


@app.get("/api/analytics/routes/{route_id}")
def analytics_route_detail(route_id: str) -> dict[str, Any]:
    data = analytics_routes()
    match = next((r for r in data["routes"] if r["route_id"] == route_id), None)
    if match is None:
        raise HTTPException(status_code=404, detail=f"Route not found: {route_id}")
    vehicles = [v for v in list_vehicles().get("vehicles", []) if str(v.get("subscribed_route_id")) == route_id]
    return {
        "route": match,
        "vehicles": vehicles,
        "generated_at_utc": data["generated_at_utc"],
        "disclosure": data["disclosure"],
    }


@app.get("/api/analytics/metro-connectivity")
def analytics_metro_connectivity() -> dict[str, Any]:
    from network_analytics import compute_metro_connectivity

    vehicles = list_vehicles().get("vehicles", [])
    crowding_rows = list_crowding().get("observations", [])
    crowding_by_vno = {
        str(c.get("vehicle_number")): c for c in crowding_rows if c.get("vehicle_number")
    }
    return compute_metro_connectivity(vehicles, crowding_by_vno)


@app.get("/api/analytics/corridors")
def analytics_corridors() -> dict[str, Any]:
    from network_analytics import compute_shared_corridors

    configured = _load_configured_route_ids()
    vehicles = list_vehicles().get("vehicles", [])
    return compute_shared_corridors(configured, vehicles)


@app.get("/api/analytics/historical")
def analytics_historical() -> dict[str, Any]:
    from network_analytics import compute_historical_summary

    return compute_historical_summary()


@app.get("/api/analytics/bunching")
def analytics_bunching(max_distance_m: float = 300.0) -> dict[str, Any]:
    from operations_analytics import compute_bus_bunching

    vehicles = list_vehicles().get("vehicles", [])
    return compute_bus_bunching(vehicles, max_bunch_distance_m=max_distance_m)


@app.get("/api/analytics/speed")
def analytics_speed() -> dict[str, Any]:
    from operations_analytics import update_and_compute_speeds

    vehicles = list_vehicles().get("vehicles", [])
    return update_and_compute_speeds(vehicles)

# Register NiceGUI live monitoring dashboard on the same FastAPI app
try:
    from dashboard import register_dashboard

    register_dashboard(app)
except Exception as _dash_exc:
    import logging as _logging

    _logging.getLogger(__name__).warning("NiceGUI dashboard not registered: %s", _dash_exc)

