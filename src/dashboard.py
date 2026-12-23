"""Bengaluru Transit Intelligence — Real-Time BMTC Operations Dashboard (NiceGUI).

Integrated into the existing FastAPI app via `ui.run_with(app)`.
Reuses `src/api.py` data-access functions directly (no self-HTTP calls,
no changes to collector, FastAPI backend, or 40-route config).
"""
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from nicegui import ui

import api as backend
import geo_analytics as ga
import metro_api
import metro_simulation
from config import DATA_DIR, PROCESSED_DIR

CROWDING_COLORS = {
    "seats_available": "#22c55e",
    "standing_only": "#f59e0b",
    "overcrowded": "#ef4444",
    "unknown": "#64748b",
}

CROWDING_LABELS = {
    "seats_available": "Seats available",
    "standing_only": "Standing only",
    "overcrowded": "Overcrowded",
    "unknown": "Unknown",
}

BENGALURU_CENTER = (12.9716, 77.5946)
DARK_TILE_URL = "https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}.png"


def _decode_polyline(encoded: str) -> list[list[float]]:
    """Decode a Google encoded polyline string into [[lat, lon], ...] pairs."""
    coords: list[list[float]] = []
    index = lat = lng = 0
    length = len(encoded)
    while index < length:
        for is_lng in (False, True):
            shift = result = 0
            while index < length:
                b = ord(encoded[index]) - 63
                index += 1
                result |= (b & 0x1F) << shift
                shift += 5
                if b < 0x20:
                    break
            delta = ~(result >> 1) if (result & 1) else (result >> 1)
            if is_lng:
                lng += delta
            else:
                lat += delta
        coords.append([lat / 1e5, lng / 1e5])
    return coords


def _load_route_catalog() -> tuple[list[str], dict[str, str], dict[str, dict[str, Any]]]:
    """Load configured route IDs (300 preferred), display names, polylines, and ordered stops."""
    cfg_path = DATA_DIR / "config" / "pilot_300_routes.json"
    if not cfg_path.exists():
        cfg_path = DATA_DIR / "config" / "pilot_100_routes.json"
    if not cfg_path.exists():
        cfg_path = DATA_DIR / "config" / "pilot_40_routes.json"
    configured: list[str] = []
    if cfg_path.exists():
        try:
            configured = json.loads(cfg_path.read_text(encoding="utf-8")).get("routes", [])
        except Exception:
            configured = []

    names: dict[str, str] = {}
    meta: dict[str, dict[str, Any]] = {}
    routes_pq = PROCESSED_DIR / "routes.parquet"
    if routes_pq.exists():
        try:
            rdf = pd.read_parquet(
                routes_pq,
                columns=["route_id", "route_name", "service_class", "start_stop_name", "end_stop_name", "polyline"],
            )
            cfg_set = set(configured)
            for _, row in rdf.iterrows():
                rid = str(row["route_id"])
                rname = str(row["route_name"]) if pd.notna(row["route_name"]) else rid
                scls = str(row["service_class"]) if pd.notna(row["service_class"]) and row["service_class"] else ""
                names[rid] = f"{rname} ({scls})" if scls else rname
                if not cfg_set or rid in cfg_set:
                    poly = str(row["polyline"]) if pd.notna(row["polyline"]) and row["polyline"] else ""
                    meta[rid] = {
                        "start_stop_name": str(row["start_stop_name"]) if pd.notna(row["start_stop_name"]) else "—",
                        "end_stop_name": str(row["end_stop_name"]) if pd.notna(row["end_stop_name"]) else "—",
                        "polyline_coords": _decode_polyline(poly) if poly else [],
                        "stops": [],
                    }
        except Exception:
            pass

    rs_pq = PROCESSED_DIR / "route_stops.parquet"
    if rs_pq.exists() and meta:
        try:
            rsdf = pd.read_parquet(rs_pq, columns=["route_id", "stop_sequence", "stop_id", "stop_name", "stop_lat", "stop_lon"])
            rsdf = rsdf[rsdf["route_id"].isin(meta.keys())].sort_values(["route_id", "stop_sequence"])
            for rid, grp in rsdf.groupby("route_id"):
                meta[rid]["stops"] = grp[["stop_id", "stop_name", "stop_lat", "stop_lon"]].to_dict("records")
        except Exception:
            pass

    return configured, names, meta


def _fetch_snapshot(configured_routes: list[str], route_names: dict[str, str]) -> dict[str, Any]:
    health = backend.health()
    vehicles_resp = backend.list_vehicles()
    crowding_resp = backend.list_crowding()
    metrics = backend.get_metrics()

    crowding_by_vno = {
        row["vehicle_number"]: row
        for row in crowding_resp.get("observations", [])
        if row.get("vehicle_number")
    }

    merged: list[dict[str, Any]] = []
    for v in vehicles_resp.get("vehicles", []):
        vno = v.get("vehicle_number")
        rid = v.get("subscribed_route_id")
        c = crowding_by_vno.get(vno) or {}
        merged.append({
            **v,
            "route_label": route_names.get(rid, rid or "—"),
            "crowding_status": c.get("crowding_status") or "unknown",
            "crowding_status_raw": c.get("crowding_status_raw"),
            "crowding_observed_at": c.get("observed_at"),
            "crowding_freshness": c.get("crowding_freshness") or "unknown",
        })

    # Route-level rollups
    by_route: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for v in merged:
        rid = v.get("subscribed_route_id")
        if rid:
            by_route[rid].append(v)

    all_route_ids = list(dict.fromkeys(configured_routes + list(by_route.keys())))
    route_stats: list[dict[str, Any]] = []
    zero_obs_routes: list[dict[str, Any]] = []

    for rid in all_route_ids:
        r_vs = by_route.get(rid, [])
        c_counts = Counter(v["crowding_status"] for v in r_vs)
        f_counts = Counter(v.get("freshness", "unknown") for v in r_vs)
        row = {
            "route_id": rid,
            "route_name": route_names.get(rid, rid),
            "vehicles": len(r_vs),
            "fresh": f_counts.get("fresh", 0),
            "delayed": f_counts.get("delayed", 0),
            "stale": f_counts.get("stale", 0),
            "seats_available": c_counts.get("seats_available", 0),
            "standing_only": c_counts.get("standing_only", 0),
            "overcrowded": c_counts.get("overcrowded", 0),
            "unknown": c_counts.get("unknown", 0),
        }
        route_stats.append(row)
        if len(r_vs) == 0:
            zero_obs_routes.append({"route_id": rid, "route_name": route_names.get(rid, rid)})

    return {
        "health": health,
        "vehicles": merged,
        "metrics": metrics,
        "route_stats": route_stats,
        "active_route_count": len(by_route),
        "configured_route_count": len(configured_routes) or len(all_route_ids),
        "zero_obs_routes": zero_obs_routes,
        "refreshed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }


def register_dashboard(app) -> None:
    configured_routes, route_names, route_meta = _load_route_catalog()

    @ui.page("/")
    def dashboard_page() -> None:
        ui.dark_mode().enable()
        ui.add_head_html(
            """
            <style>
              body { background: #0a0f1c; color: #e2e8f0; font-family: Inter, -apple-system, BlinkMacSystemFont, sans-serif; }
              .ops-card {
                background: #111827;
                border: 1px solid #1f2937;
                border-radius: 10px;
                padding: 14px 16px;
              }
              .kpi-label { color: #94a3b8; font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em; }
              .kpi-value { color: #f8fafc; font-size: 22px; font-weight: 700; line-height: 1.2; margin-top: 2px; }
              .kpi-sub { color: #64748b; font-size: 11px; margin-top: 2px; }
              .leaflet-tile-pane { filter: invert(100%) hue-rotate(180deg) brightness(92%) contrast(90%); }
              .q-tab { text-transform: none; font-weight: 500; }
            </style>
            """
        )

        selected_vno: dict[str, Optional[str]] = {"value": None}
        latest_cache: dict[str, dict[str, Any]] = {}
        latest_trains_cache: dict[str, dict[str, Any]] = {}
        marker_layers: list[Any] = []
        route_overlay_layers: list[Any] = []
        metro_overlay_layers: list[Any] = []
        train_sim_layers: list[Any] = []
        metro_net = metro_api.get_metro_network()

        # --- Header ---
        with ui.row().classes("w-full items-center justify-between px-6 py-3 border-b border-slate-800 bg-slate-950"):
            with ui.column().classes("gap-0"):
                ui.label("Bengaluru Transit Intelligence").classes("text-base font-bold text-slate-100")
                ui.label("BMTC Real-Time Operations & Crowding Analytics").classes("text-xs text-slate-400")
            with ui.row().classes("items-center gap-3"):
                route_options = {"ALL": f"All routes ({len(configured_routes) or 40})"}
                for rid in configured_routes:
                    route_options[rid] = f"{route_names.get(rid, rid)} [{rid}]"
                route_filter = ui.select(route_options, value="ALL", label="Route filter").props("dense outlined dark").classes("w-64")
                api_badge = ui.badge("API: checking", color="grey").classes("px-2.5 py-1 text-xs")
                last_update_lbl = ui.label("Updated: —").classes("text-xs text-slate-400 font-mono")

        # --- Main Container ---
        with ui.column().classes("w-full max-w-[1680px] mx-auto px-6 py-4 gap-4"):
            # Compact KPI strip
            with ui.grid(columns=6).classes("w-full gap-3"):
                with ui.column().classes("ops-card border-t-2 border-cyan-500"):
                    ui.label("Active Vehicles").classes("kpi-label")
                    kpi_vehicles = ui.label("—").classes("kpi-value")
                    kpi_vehicles_sub = ui.label("Unique vNos").classes("kpi-sub")
                with ui.column().classes("ops-card border-t-2 border-sky-500"):
                    ui.label("Active Routes").classes("kpi-label")
                    kpi_routes = ui.label("—").classes("kpi-value")
                    kpi_routes_sub = ui.label("Of configured").classes("kpi-sub")
                with ui.column().classes("ops-card border-t-2 border-emerald-500"):
                    ui.label("Fresh GPS").classes("kpi-label")
                    kpi_fresh = ui.label("—").classes("kpi-value text-emerald-400")
                    kpi_fresh_sub = ui.label("Age 0–60s").classes("kpi-sub")
                with ui.column().classes("ops-card border-t-2 border-indigo-500"):
                    ui.label("Known Crowding").classes("kpi-label")
                    kpi_known = ui.label("—").classes("kpi-value")
                    kpi_known_sub = ui.label("Excl. status -1").classes("kpi-sub")
                with ui.column().classes("ops-card border-t-2 border-red-500"):
                    ui.label("Overcrowded").classes("kpi-label")
                    kpi_over = ui.label("—").classes("kpi-value text-red-400")
                    ui.label("Status 2 / 5").classes("kpi-sub")
                with ui.column().classes("ops-card border-t-2 border-amber-500"):
                    ui.label("Collector").classes("kpi-label")
                    kpi_collector = ui.label("—").classes("text-xs font-semibold text-amber-400 mt-1")
                    kpi_source = ui.label("—").classes("kpi-sub font-mono")

            # 7 Clean Tabs
            with ui.tabs().classes("w-full text-slate-300 border-b border-slate-800") as tabs:
                tab_live = ui.tab("Live Vehicle Monitoring")
                tab_crowd = ui.tab("Crowding Analytics")
                tab_routes = ui.tab("Route Analytics")
                tab_metro_conn = ui.tab("Metro Connectivity")
                tab_hist = ui.tab("Historical Analytics")
                tab_health = ui.tab("System Health")
                tab_planner = ui.tab("Journey Planner")

            with ui.tab_panels(tabs, value=tab_live).classes("w-full bg-transparent p-0"):
                # === A. LIVE VEHICLE MONITORING ===
                with ui.tab_panel(tab_live).classes("p-0 pt-2 gap-4"):
                    with ui.row().classes("w-full gap-4 items-start no-wrap"):
                        with ui.column().classes("ops-card flex-grow gap-2").style("min-width: 66%"):
                            with ui.row().classes("w-full items-center justify-between flex-wrap gap-2"):
                                ui.label("Bengaluru Live Fleet Map").classes("text-sm font-semibold text-slate-200")
                                with ui.row().classes("items-center gap-2 text-xs"):
                                    layer_select = ui.select(
                                        {
                                            "vehicles": "Vehicles",
                                            "bus_density": "Bus Density Heatmap",
                                            "crowding_heatmap": "Crowding Heatmap",
                                            "route_segments": "Route Segments",
                                            "speed_congestion": "Speed / Congestion",
                                        },
                                        value="vehicles",
                                    ).props("dense outlined dark").classes("w-44")
                                    window_select = ui.select(
                                        {5: "5 min", 15: "15 min", 30: "30 min", 60: "60 min"},
                                        value=15,
                                    ).props("dense outlined dark").classes("w-24")
                                    map_style_select = ui.select(
                                        {
                                            "dark": "Dark",
                                            "light": "Light",
                                            "plain": "Plain",
                                            "terrain": "Color",
                                        },
                                        value="dark",
                                    ).props("dense outlined dark").classes("w-28")

                                    def _apply_map_style() -> None:
                                        filters = {
                                            "dark": "invert(0.92) hue-rotate(180deg) brightness(0.85) contrast(0.9)",
                                            "light": "grayscale(0.55) brightness(1.06) contrast(0.92)",
                                            "plain": "grayscale(0.98) brightness(1.12) contrast(0.82)",
                                            "terrain": "none",
                                        }
                                        css_filter = filters.get(map_style_select.value, filters["dark"])
                                        ui.run_javascript(f"""
                                            (() => {{
                                                const el = getElement({lmap.id});
                                                if (!el || !el.$el) return;
                                                const pane = el.$el.querySelector('.leaflet-tile-pane');
                                                if (pane) pane.style.filter = {json.dumps(css_filter)};
                                            }})();
                                        """)

                                    map_style_select.on("update:model-value", lambda: _apply_map_style())
                                    include_stale_toggle = ui.switch("Stale", value=False).props("dense dark color=amber")
                                    solo_toggle = ui.switch("Solo", value=False).props("dense dark color=sky")
                                    bus_toggle = ui.switch("Bus", value=True).props("dense dark color=cyan")
                                    metro_toggle = ui.switch("Metro", value=False).props("dense dark color=purple")
                                    trains_toggle = ui.switch("Trains (Sim)", value=False).props("dense dark color=pink")
                                    clear_sel_btn = ui.button("Clear Selection").props("dense outline color=amber size=sm")
                                    ui.label("● Seats").style("color:#22c55e")
                                    ui.label("● Standing").style("color:#f59e0b")
                                    ui.label("● Overcrowded").style("color:#ef4444")
                                    ui.label("● Unknown").style("color:#64748b")
                            lmap = ui.leaflet(
                                center=BENGALURU_CENTER,
                                zoom=11,
                                options={"zoomControl": True, "preferCanvas": True},
                            ).classes("w-full rounded-lg").style("height: 490px; background: #0f172a;")
                            map_notice = ui.label("").classes("text-xs text-amber-400")

                        with ui.column().classes("gap-4").style("width: 32%; min-width: 300px"):
                            with ui.column().classes("ops-card w-full gap-1"):
                                ui.label("Vehicle Inspector").classes("text-sm font-semibold text-slate-200 mb-1")
                                veh_panel = ui.column().classes("w-full gap-1 text-xs")
                                with veh_panel:
                                    ui.label("Click a row in the table below to inspect a vehicle.").classes("text-slate-400")

                    with ui.column().classes("ops-card w-full gap-2"):
                        with ui.row().classes("w-full items-center justify-between"):
                            ui.label("Live Vehicle Observations").classes("text-sm font-semibold text-slate-200")
                            search_input = ui.input(placeholder="Search vehicle or route...").props("dense outlined dark").classes("w-64")
                        v_cols = [
                            {"name": "vehicle_number", "label": "Vehicle", "field": "vehicle_number", "sortable": True},
                            {"name": "route_label", "label": "Route", "field": "route_label", "sortable": True},
                            {"name": "subscribed_route_id", "label": "Route ID", "field": "subscribed_route_id", "sortable": True},
                            {"name": "crowding_status", "label": "Crowding", "field": "crowding_status", "sortable": True},
                            {"name": "eta_seconds", "label": "ETA (s)", "field": "eta_seconds", "sortable": True},
                            {"name": "freshness", "label": "GPS Freshness", "field": "freshness", "sortable": True},
                            {"name": "crowding_freshness", "label": "Crowding Freshness", "field": "crowding_freshness", "sortable": True},
                            {"name": "telemetry_timestamp", "label": "Telemetry (UTC)", "field": "telemetry_timestamp", "sortable": True},
                        ]
                        veh_table = ui.table(columns=v_cols, rows=[], row_key="vehicle_number", pagination=10).classes("w-full")

                # === B. PASSENGER CROWDING ANALYTICS ===
                with ui.tab_panel(tab_crowd).classes("p-0 pt-2 gap-4"):
                    with ui.row().classes("w-full gap-4 items-start no-wrap"):
                        with ui.column().classes("ops-card gap-2").style("width: 38%; min-width: 320px"):
                            ui.label("Crowding Distribution").classes("text-sm font-semibold text-slate-200")
                            ui.label("Latest observed status per vehicle (not full BMTC fleet).").classes("text-xs text-slate-500")
                            crowd_chart = ui.echart({
                                "backgroundColor": "transparent",
                                "tooltip": {"trigger": "item", "formatter": "{b}: {c} ({d}%)"},
                                "legend": {"bottom": 0, "textStyle": {"color": "#94a3b8", "fontSize": 11}},
                                "series": [{
                                    "type": "pie",
                                    "radius": ["45%", "72%"],
                                    "label": {"color": "#e2e8f0", "fontSize": 11},
                                    "data": [],
                                }],
                            }).classes("w-full").style("height: 290px")
                            crowd_bars = ui.column().classes("w-full gap-2 mt-1")

                        with ui.column().classes("ops-card flex-grow gap-2"):
                            ui.label("Route-Level Crowding Breakdown").classes("text-sm font-semibold text-slate-200")
                            rc_cols = [
                                {"name": "route_name", "label": "Route", "field": "route_name", "sortable": True},
                                {"name": "route_id", "label": "ID", "field": "route_id", "sortable": True},
                                {"name": "vehicles", "label": "Vehicles", "field": "vehicles", "sortable": True},
                                {"name": "seats_available", "label": "Seats", "field": "seats_available", "sortable": True},
                                {"name": "standing_only", "label": "Standing", "field": "standing_only", "sortable": True},
                                {"name": "overcrowded", "label": "Overcrowded", "field": "overcrowded", "sortable": True},
                                {"name": "unknown", "label": "Unknown", "field": "unknown", "sortable": True},
                            ]
                            route_crowd_table = ui.table(columns=rc_cols, rows=[], row_key="route_id", pagination=12).classes("w-full")

                    with ui.column().classes("ops-card w-full gap-2"):
                        with ui.row().classes("w-full items-center justify-between"):
                            with ui.column().classes("gap-0"):
                                ui.label("Historical Hour-of-Day (IST) × Route Heatmap").classes("text-sm font-semibold text-slate-200")
                                ui.label("Excludes unknown from denominators; cached from historical Parquet files.").classes("text-xs text-slate-500")
                            temporal_metric = ui.select(
                                {
                                    "overcrowded": "Overcrowded %",
                                    "standing_only": "Standing only %",
                                    "seats_available": "Seats available %",
                                },
                                value="overcrowded",
                            ).props("dense outlined dark").classes("w-44")
                        temporal_chart = ui.echart({
                            "backgroundColor": "transparent",
                            "tooltip": {"position": "top"},
                            "grid": {"left": "13%", "right": "8%", "top": "8%", "bottom": "18%"},
                            "xAxis": {"type": "category", "data": [], "axisLabel": {"color": "#94a3b8", "fontSize": 11}},
                            "yAxis": {"type": "category", "data": [], "axisLabel": {"color": "#e2e8f0", "fontSize": 10}},
                            "visualMap": {
                                "min": 0,
                                "max": 100,
                                "calculable": True,
                                "orient": "horizontal",
                                "left": "center",
                                "bottom": 0,
                                "textStyle": {"color": "#94a3b8"},
                                "inRange": {"color": ["#0f172a", "#1e3a8a", "#f59e0b", "#ef4444"]},
                            },
                            "series": [{"type": "heatmap", "data": [], "label": {"show": True, "color": "#f8fafc", "fontSize": 10}}],
                        }).classes("w-full").style("height: 360px")
                        temporal_meta_lbl = ui.label("").classes("text-xs text-slate-500 font-mono")

                # === C. ROUTE ANALYTICS ===
                with ui.tab_panel(tab_routes).classes("p-0 pt-2 gap-4"):
                    with ui.row().classes("w-full gap-4 items-start no-wrap"):
                        with ui.column().classes("ops-card flex-grow gap-2"):
                            ui.label("Per-Route Coverage & Freshness").classes("text-sm font-semibold text-slate-200")
                            ra_cols = [
                                {"name": "route_name", "label": "Route", "field": "route_name", "sortable": True},
                                {"name": "route_id", "label": "Route ID", "field": "route_id", "sortable": True},
                                {"name": "vehicles", "label": "Vehicles", "field": "vehicles", "sortable": True},
                                {"name": "fresh", "label": "Fresh", "field": "fresh", "sortable": True},
                                {"name": "delayed", "label": "Delayed", "field": "delayed", "sortable": True},
                                {"name": "stale", "label": "Stale", "field": "stale", "sortable": True},
                            ]
                            route_analytics_table = ui.table(columns=ra_cols, rows=[], row_key="route_id", pagination=15).classes("w-full")

                        with ui.column().classes("ops-card gap-2").style("width: 30%; min-width: 260px"):
                            ui.label("Routes With 0 Observed Vehicles").classes("text-sm font-semibold text-slate-200")
                            ui.label("Subscribed successfully, but no vehicles present in latest snapshot.").classes("text-xs text-slate-500")
                            zero_routes_col = ui.column().classes("w-full gap-1 text-xs")

                # === D. SYSTEM HEALTH ===
                with ui.tab_panel(tab_health).classes("p-0 pt-2 gap-4"):
                    with ui.row().classes("w-full gap-4 items-start no-wrap"):
                        with ui.column().classes("ops-card flex-grow gap-1"):
                            ui.label("Collector & API Health").classes("text-sm font-semibold text-slate-200 mb-1")
                            health_panel = ui.column().classes("w-full gap-1 text-xs")
                        with ui.column().classes("ops-card flex-grow gap-1"):
                            ui.label("Latest Run Metrics (Validation Report)").classes("text-sm font-semibold text-slate-200 mb-1")
                            metrics_panel = ui.column().classes("w-full gap-1 text-xs")

                # === E. MULTIMODAL JOURNEY PLANNER (Phase 5) ===
                with ui.tab_panel(tab_planner).classes("p-0 pt-2 gap-4"):
                    with ui.column().classes("ops-card w-full gap-3"):
                        ui.label("Multimodal Bengaluru Journey Planner").classes("text-sm font-semibold text-slate-200")
                        ui.label(
                            "Combines static BMTC routes, Namma Metro (official BMRCL frequency bands), and approximate "
                            "straight-line walk transfers (<= 500 m). Durations are estimates — not live bus ETAs."
                        ).classes("text-xs text-slate-400")
                        with ui.row().classes("w-full gap-3 items-end flex-wrap"):
                            jp_origin_q = ui.input(label="Search Origin", placeholder="e.g. Majestic, Indiranagar...").props("dense outlined dark").classes("w-60")
                            jp_origin_sel = ui.select({}, label="Select Origin").props("dense outlined dark").classes("w-72")
                            jp_dest_q = ui.input(label="Search Destination", placeholder="e.g. Silk Board, Whitefield...").props("dense outlined dark").classes("w-60")
                            jp_dest_sel = ui.select({}, label="Select Destination").props("dense outlined dark").classes("w-72")

                        def _jp_lookup(query: str, target_sel: Any) -> None:
                            from planner_api import planner_search
                            q = (query or "").strip()
                            if len(q) < 2:
                                return
                            res = planner_search(q=q, limit=15, mode="ALL").get("results", [])
                            opts = {f"{r['mode']}:{r['id']}": f"[{r['mode']}] {r['name']} ({r['id']})" for r in res}
                            target_sel.options = opts
                            target_sel.value = next(iter(opts.keys()), None)
                            target_sel.update()

                        jp_origin_q.on("keydown.enter", lambda: _jp_lookup(jp_origin_q.value, jp_origin_sel))
                        jp_dest_q.on("keydown.enter", lambda: _jp_lookup(jp_dest_q.value, jp_dest_sel))

                        jp_results = ui.column().classes("w-full gap-3 pt-2")

                        def _jp_swap() -> None:
                            jp_origin_sel.options, jp_dest_sel.options = dict(jp_dest_sel.options or {}), dict(jp_origin_sel.options or {})
                            jp_origin_sel.value, jp_dest_sel.value = jp_dest_sel.value, jp_origin_sel.value
                            jp_origin_sel.update()
                            jp_dest_sel.update()

                        def _jp_clear_map() -> None:
                            ui.run_javascript(f"""
                                (() => {{
                                    const el = getElement({lmap.id});
                                    if (!el || !el.map || !el.map._bmtcJourneyGroup) return;
                                    el.map._bmtcJourneyGroup.clearLayers();
                                }})();
                            """)

                        def _jp_show_on_map(alt: dict[str, Any]) -> None:
                            from planner_api import get_graph
                            g = get_graph()
                            line_colors = {
                                "PURPLE": "#a855f7",
                                "GREEN": "#22c55e",
                                "YELLOW": "#eab308",
                                "PINK": "#ec4899",
                            }
                            draw_legs: list[dict[str, Any]] = []
                            pts: list[list[float]] = []

                            def _node_ll(mode: str, nid: str) -> Optional[list[float]]:
                                n = g.nodes.get((mode, str(nid)))
                                return [float(n["lat"]), float(n["lon"])] if n else None

                            for leg in alt.get("legs", []):
                                kind = leg["kind"]
                                fm = "METRO" if kind == "METRO" else "BMTC"
                                tm = "METRO" if kind == "METRO" else "BMTC"
                                if kind == "WALK":
                                    p1 = _node_ll("BMTC", leg["from_id"]) or _node_ll("METRO", leg["from_id"])
                                    p2 = _node_ll("METRO", leg["to_id"]) or _node_ll("BMTC", leg["to_id"])
                                    if p1 and p2:
                                        draw_legs.append({"coords": [p1, p2], "color": "#f59e0b", "weight": 4, "dash": "6 6", "label": f"Walk ~{leg.get('distance_m', 0):.0f}m (approx)"})
                                        pts.extend([p1, p2])
                                    continue
                                p1 = _node_ll(fm, leg["from_id"])
                                p2 = _node_ll(tm, leg["to_id"])
                                if kind == "BUS":
                                    rid = str(leg.get("route_id") or "")
                                    poly = (route_meta.get(rid) or {}).get("polyline_coords") or []
                                    coords = poly if poly else ([p1, p2] if p1 and p2 else [])
                                    if coords:
                                        draw_legs.append({"coords": coords, "color": "#38bdf8", "weight": 5, "dash": "" if poly else "4 4", "label": f"BUS {leg.get('route_name', rid)}"})
                                        pts.extend([coords[0], coords[-1]])
                                elif kind == "METRO":
                                    lid = str(leg.get("line_id") or "").upper()
                                    color = line_colors.get(lid, "#a855f7")
                                    if p1 and p2:
                                        draw_legs.append({"coords": [p1, p2], "color": color, "weight": 5, "dash": "", "label": f"METRO {lid}"})
                                        pts.extend([p1, p2])

                            orig = alt.get("origin") or {}
                            dest = alt.get("destination") or {}
                            o_ll = [float(orig["lat"]), float(orig["lon"])] if orig.get("lat") is not None else None
                            d_ll = [float(dest["lat"]), float(dest["lon"])] if dest.get("lat") is not None else None
                            payload = {"legs": draw_legs, "origin": o_ll, "dest": d_ll, "origin_name": orig.get("name", "Origin"), "dest_name": dest.get("name", "Destination"), "bounds": pts}
                            tabs.value = tab_live
                            ui.run_javascript(f"""
                                (() => {{
                                    const el = getElement({lmap.id});
                                    if (!el || !el.map) return;
                                    const map = el.map;
                                    if (!map._bmtcJourneyGroup) {{
                                        map._bmtcJourneyGroup = L.layerGroup().addTo(map);
                                    }}
                                    const grp = map._bmtcJourneyGroup;
                                    grp.clearLayers();
                                    const data = {json.dumps(payload)};
                                    for (const leg of data.legs) {{
                                        L.polyline(leg.coords, {{
                                            color: leg.color, weight: leg.weight, opacity: 0.92,
                                            dashArray: leg.dash || null
                                        }}).bindTooltip(leg.label).addTo(grp);
                                    }}
                                    if (data.origin) {{
                                        L.circleMarker(data.origin, {{radius: 9, color: '#ffffff', weight: 2, fillColor: '#22c55e', fillOpacity: 1}}).bindTooltip('Origin: ' + data.origin_name).addTo(grp);
                                    }}
                                    if (data.dest) {{
                                        L.circleMarker(data.dest, {{radius: 9, color: '#ffffff', weight: 2, fillColor: '#ef4444', fillOpacity: 1}}).bindTooltip('Destination: ' + data.dest_name).addTo(grp);
                                    }}
                                    if (data.bounds && data.bounds.length >= 2) {{
                                        map.fitBounds(data.bounds, {{padding: [40, 40]}});
                                    }}
                                }})();
                            """)

                        def _jp_plan() -> None:
                            from planner_api import get_graph
                            jp_results.clear()
                            if not jp_origin_sel.value or not jp_dest_sel.value:
                                with jp_results:
                                    ui.label("Search and select both an origin and a destination first.").classes("text-xs text-amber-400")
                                return
                            om, oid = jp_origin_sel.value.split(":", 1)
                            dm, did = jp_dest_sel.value.split(":", 1)
                            g = get_graph()
                            if (om, oid) == (dm, did):
                                with jp_results:
                                    ui.label("Origin and destination are the same.").classes("text-xs text-amber-400")
                                return
                            alts = g.plan_journeys((om, oid), (dm, did))
                            with jp_results:
                                if not alts:
                                    ui.label("No valid multimodal route found between the selected locations.").classes("text-xs text-red-400")
                                    return
                                for idx, alt in enumerate(alts, 1):
                                    mins = alt["total_duration_s"] / 60.0
                                    wait_m = alt["expected_wait_s"] / 60.0
                                    walk_m = alt["total_walk_distance_m"]
                                    with ui.column().classes("ops-card w-full gap-1 border border-slate-700/80"):
                                        with ui.row().classes("w-full justify-between items-center"):
                                            ui.label(f"Option {idx} — {alt.get('strategy', 'route').replace('_', ' ').title()}").classes("text-xs font-semibold text-cyan-400")
                                            with ui.row().classes("items-center gap-3"):
                                                ui.label(f"~{mins:.1f} min  |  {alt['transfers']} transfer(s)  |  wait ~{wait_m:.1f}m  |  walk ~{walk_m:.0f}m").classes("text-xs font-mono text-slate-200")
                                                ui.button("Show on Map", on_click=lambda a=alt: _jp_show_on_map(a)).props("dense outline color=cyan size=sm")
                                        for leg in alt["legs"]:
                                            kind = leg["kind"]
                                            label = f"{kind}"
                                            if kind == "BUS":
                                                label = f"BUS {leg.get('route_name', leg.get('route_id'))}"
                                            elif kind == "METRO":
                                                label = f"METRO {leg.get('line_id', '')}"
                                            elif kind == "WALK":
                                                label = f"WALK (approx ~{leg.get('distance_m', 0):.0f}m)"
                                            ui.label(
                                                f"• {label}: {leg['from_name']} → {leg['to_name']} (~{leg['duration_s']/60.0:.1f} min)"
                                            ).classes("text-xs text-slate-300")
                                        ui.label(alt.get("disclosure", "")).classes("text-[11px] text-slate-500 pt-1")

                        with ui.row().classes("gap-2"):
                            ui.button("Find Stops", on_click=lambda: (_jp_lookup(jp_origin_q.value, jp_origin_sel), _jp_lookup(jp_dest_q.value, jp_dest_sel))).props("dense outline color=cyan")
                            ui.button("Swap", on_click=_jp_swap).props("dense outline color=grey")
                            ui.button("Plan Journey", on_click=_jp_plan).props("dense color=primary")
                            ui.button("Clear Journey", on_click=_jp_clear_map).props("dense outline color=amber")

                # === F. METRO CONNECTIVITY (Stage 2 UI) ===
                with ui.tab_panel(tab_metro_conn).classes("p-0 pt-2 gap-4"):
                    with ui.column().classes("ops-card w-full gap-3"):
                        with ui.row().classes("w-full justify-between items-center"):
                            ui.label("BMTC–Metro Proximity Connectivity (300 m / 500 m)").classes("text-sm font-semibold text-slate-200")
                            mc_btn = ui.button("Load / Refresh Connectivity").props("dense outline color=cyan")
                        ui.label(
                            "Straight-line proximity around all 88 Namma Metro stations — not verified pedestrian paths."
                        ).classes("text-xs text-slate-400")
                        mc_cols = [
                            {"name": "station_name", "label": "Metro Station", "field": "station_name", "sortable": True},
                            {"name": "bmtc_stops_300m", "label": "Stops 300m", "field": "bmtc_stops_300m", "sortable": True},
                            {"name": "bmtc_stops_500m", "label": "Stops 500m", "field": "bmtc_stops_500m", "sortable": True},
                            {"name": "distinct_routes_500m", "label": "Routes 500m", "field": "distinct_routes_500m", "sortable": True},
                            {"name": "observed_vehicles_500m", "label": "Live Buses", "field": "observed_vehicles_500m", "sortable": True},
                        ]
                        mc_table = ui.table(columns=mc_cols, rows=[], row_key="station_id", pagination=12).classes("w-full")

                        def _load_mc() -> None:
                            from network_analytics import compute_metro_connectivity
                            vehicles_now = backend.list_vehicles().get("vehicles", [])
                            c_rows = backend.list_crowding().get("observations", [])
                            c_map = {str(c.get("vehicle_number")): c for c in c_rows if c.get("vehicle_number")}
                            res = compute_metro_connectivity(vehicles_now, c_map)
                            mc_table.rows = res.get("stations", [])
                            mc_table.update()

                        mc_btn.on("click", _load_mc)

                # === G. HISTORICAL ANALYTICS (Stage 4 UI) ===
                with ui.tab_panel(tab_hist).classes("p-0 pt-2 gap-4"):
                    with ui.column().classes("ops-card w-full gap-3"):
                        with ui.row().classes("w-full justify-between items-center"):
                            ui.label("Historical Descriptive Analytics (Cleaned Parquet)").classes("text-sm font-semibold text-slate-200")
                            ha_btn = ui.button("Load Historical Summary").props("dense outline color=cyan")
                        ha_meta = ui.label("Click 'Load Historical Summary' to view cached stats.").classes("text-xs text-slate-400")
                        ha_chart = ui.echart({
                            "backgroundColor": "transparent",
                            "tooltip": {"trigger": "axis"},
                            "xAxis": {"type": "category", "data": [], "axisLabel": {"color": "#94a3b8"}},
                            "yAxis": {"type": "value", "axisLabel": {"color": "#94a3b8"}, "splitLine": {"lineStyle": {"color": "#1e293b"}}},
                            "series": [{"name": "GPS Observations", "type": "bar", "data": [], "itemStyle": {"color": "#38bdf8"}}],
                        }).classes("w-full").style("height: 280px;")

                        def _load_ha() -> None:
                            from network_analytics import compute_historical_summary
                            res = compute_historical_summary()
                            if res.get("status") != "ok":
                                ha_meta.set_text(str(res.get("reason", "Unavailable")))
                                return
                            ha_meta.set_text(
                                f"Clean GPS: {res['total_clean_gps_rows']:,} rows  |  "
                                f"Vehicles: {res['unique_vehicles']}  |  Routes: {res['unique_routes']}  |  "
                                f"IST Hours: {len(res['ist_hours_present'])}/24  |  "
                                f"Missing hours: {res['ist_hours_missing']}"
                            )
                            hourly = res.get("hourly_gps", [])
                            ha_chart.options["xAxis"]["data"] = [f"{int(r['hour_ist']):02d}:00" for r in hourly]
                            ha_chart.options["series"][0]["data"] = [int(r["observations"]) for r in hourly]
                            ha_chart.update()

                        ha_btn.on("click", _load_ha)

        def clear_route_overlay() -> None:
            for layer in route_overlay_layers:
                try:
                    lmap.remove_layer(layer)
                except Exception:
                    pass
            route_overlay_layers.clear()

        def draw_route_overlay(v: dict[str, Any]) -> tuple[list[dict[str, Any]], str, str, str]:
            clear_route_overlay()
            rid = v.get("subscribed_route_id")
            info = route_meta.get(rid) if rid else None
            if not info:
                return [], "—", "—", "—"

            coords = info.get("polyline_coords") or []
            if coords:
                poly_layer = lmap.generic_layer(
                    name="polyline",
                    args=[coords, {"color": "#38bdf8", "weight": 3.5, "opacity": 0.85}],
                )
                route_overlay_layers.append(poly_layer)

            stops = info.get("stops") or []
            next_stop_id = v.get("next_stop_id")
            next_idx = next((i for i, s in enumerate(stops) if s.get("stop_id") == next_stop_id), -1)
            stops_ahead = stops[next_idx:] if next_idx >= 0 else []
            next_stop_name = stops[next_idx]["stop_name"] if next_idx >= 0 else (next_stop_id or "—")

            for i, s in enumerate(stops_ahead):
                slat, slon = s.get("stop_lat"), s.get("stop_lon")
                if slat is None or slon is None:
                    continue
                is_end = (i == len(stops_ahead) - 1)
                dot = lmap.generic_layer(
                    name="circleMarker",
                    args=[
                        [slat, slon],
                        {
                            "radius": 6 if is_end else 3.5,
                            "color": "#a855f7" if is_end else "#38bdf8",
                            "weight": 1.5,
                            "fillColor": "#a855f7" if is_end else "#0ea5e9",
                            "fillOpacity": 0.95,
                        },
                    ],
                )
                route_overlay_layers.append(dot)

            if stops:
                s0 = stops[0]
                if s0.get("stop_lat") is not None and s0.get("stop_lon") is not None:
                    start_dot = lmap.generic_layer(
                        name="circleMarker",
                        args=[
                            [s0["stop_lat"], s0["stop_lon"]],
                            {"radius": 6, "color": "#22c55e", "weight": 2, "fillColor": "#15803d", "fillOpacity": 0.95},
                        ],
                    )
                    route_overlay_layers.append(start_dot)

            return stops_ahead, info.get("start_stop_name", "—"), info.get("end_stop_name", "—"), next_stop_name

        def render_vehicle_detail(vno: Optional[str]) -> None:
            veh_panel.clear()
            with veh_panel:
                v = latest_cache.get(vno) if vno else None
                if not v:
                    clear_route_overlay()
                    ui.label("Click any bus circle on the map (or a table row) to view its route & stops ahead.").classes("text-slate-400")
                    return
                stops_ahead, start_name, end_name, next_name = draw_route_overlay(v)
                with ui.row().classes("w-full items-center justify-between mb-1"):
                    ui.label(str(v.get("vehicle_number"))).classes("text-sm font-bold font-mono text-sky-400")
                    ui.button("Clear", on_click=lambda: (selected_vno.__setitem__("value", None), render_vehicle_detail(None))).props("flat dense size=xs color=grey")
                items = [
                    ("Route", v.get("route_label")),
                    ("Route ID", v.get("subscribed_route_id")),
                    ("Start Stop", start_name),
                    ("End Stop", end_name),
                    ("Next Stop", next_name),
                    ("Stops Ahead", str(len(stops_ahead))),
                    ("Coordinates", f"{v.get('latitude')}, {v.get('longitude')}"),
                    ("Bearing", f"{v.get('bearing')}°" if v.get("bearing") is not None else "—"),
                    ("ETA (next stop)", f"{v.get('eta_seconds')} s" if v.get("eta_seconds") is not None else "—"),
                    ("GPS Freshness", v.get("freshness")),
                    ("Crowding Status", f"{CROWDING_LABELS.get(v.get('crowding_status'), 'Unknown')} (raw: {v.get('crowding_status_raw')})"),
                    ("Crowding Freshness", v.get("crowding_freshness")),
                    ("Telemetry Time", v.get("telemetry_timestamp")),
                ]
                for k, val in items:
                    with ui.row().classes("w-full justify-between border-b border-slate-800/70 py-1"):
                        ui.label(k).classes("text-slate-400")
                        ui.label(str(val) if val is not None else "—").classes("font-mono text-slate-100 text-right")
                if stops_ahead:
                    ui.label("Upcoming stops:").classes("text-slate-400 mt-2")
                    with ui.column().classes("w-full max-h-36 overflow-y-auto gap-0.5 pl-2 border-l border-sky-500/40"):
                        for idx, st in enumerate(stops_ahead[:15], 1):
                            ui.label(f"{idx}. {st.get('stop_name')}").classes("text-[11px] text-slate-300")
                        if len(stops_ahead) > 15:
                            ui.label(f"... +{len(stops_ahead) - 15} more stops").classes("text-[11px] text-slate-500")

        def refresh() -> None:
            try:
                snap = _fetch_snapshot(configured_routes, route_names)
            except Exception as exc:
                api_badge.set_text("API: error")
                api_badge.props("color=negative")
                map_notice.set_text(f"Backend read error: {exc}")
                return

            h = snap["health"]
            all_vehicles = snap["vehicles"]
            metrics = snap["metrics"]
            selected_route = route_filter.value or "ALL"

            vehicles = (
                all_vehicles if selected_route == "ALL"
                else [v for v in all_vehicles if v.get("subscribed_route_id") == selected_route]
            )
            latest_cache.clear()
            for v in all_vehicles:
                if v.get("vehicle_number"):
                    latest_cache[v["vehicle_number"]] = v

            api_badge.set_text("API: online")
            api_badge.props("color=positive")
            last_update_lbl.set_text(f"Updated: {snap['refreshed_at']}")

            fresh_cnt = sum(1 for v in vehicles if v.get("freshness") == "fresh")
            known_cnt = sum(1 for v in vehicles if v.get("crowding_status") != "unknown")
            over_cnt = sum(1 for v in vehicles if v.get("crowding_status") == "overcrowded")

            kpi_vehicles.set_text(str(len(vehicles)))
            kpi_vehicles_sub.set_text(f"Total in state: {len(all_vehicles)}")
            kpi_routes.set_text(f"{snap['active_route_count']} / {snap['configured_route_count']}")
            kpi_routes_sub.set_text(f"{len(snap['zero_obs_routes'])} with 0 obs")
            kpi_fresh.set_text(str(fresh_cnt))
            kpi_known.set_text(str(known_cnt))
            kpi_known_sub.set_text(f"{len(vehicles) - known_cnt} unknown")
            kpi_over.set_text(str(over_cnt))
            kpi_collector.set_text(str(h.get("collector_process_status", "unknown")).replace("_", " "))
            kpi_source.set_text(str(h.get("data_source", "—")))

            # Update map markers using a single batched JS diffing call (canvas-backed)
            # Only draw individual bus markers when layer_select == "vehicles"
            payload: list[list[Any]] = []
            if not bus_toggle.value:
                map_notice.set_text("Bus layer hidden. Toggle 'Bus' on to show BMTC vehicles/heatmaps.")
            elif layer_select.value != "vehicles":
                map_notice.set_text("")
            elif not vehicles:
                map_notice.set_text("No vehicle positions for the selected filter.")
            else:
                map_notice.set_text("")
                solo_rid = None
                if solo_toggle.value and selected_vno.get("value"):
                    sv = latest_cache.get(selected_vno["value"])
                    solo_rid = sv.get("subscribed_route_id") if sv else None
                for v in vehicles:
                    if solo_rid and v.get("subscribed_route_id") != solo_rid:
                        continue
                    lat, lon = v.get("latitude"), v.get("longitude")
                    if lat is None or lon is None:
                        continue
                    vno = str(v.get("vehicle_number") or "")
                    if not vno:
                        continue
                    c_status = v.get("crowding_status", "unknown")
                    fill_color = CROWDING_COLORS.get(c_status, "#64748b")
                    f_status = v.get("freshness", "unknown")
                    is_stale = f_status == "stale"
                    is_delayed = f_status == "delayed"
                    radius = 6 if is_stale else 7
                    stroke = "#475569" if is_stale else ("#facc15" if is_delayed else "#f8fafc")
                    opacity = 0.35 if is_stale else 0.9
                    dash = "3 3" if is_stale else ""
                    payload.append([vno, float(lat), float(lon), radius, stroke, fill_color, opacity, dash])

            map_id = lmap.id
            ui.run_javascript(f"""
                (() => {{
                    const el = getElement({map_id});
                    if (!el || !el.map) return;
                    const map = el.map;
                    if (!map._bmtcBusGroup) {{
                        map._bmtcBusGroup = L.layerGroup().addTo(map);
                        map._bmtcBusMarkers = {{}};
                    }}
                    const group = map._bmtcBusGroup;
                    const markers = map._bmtcBusMarkers;
                    const incoming = {json.dumps(payload)};
                    const seen = new Set();
                    for (const row of incoming) {{
                        const [vno, lat, lon, radius, stroke, fillColor, fillOpacity, dashArray] = row;
                        seen.add(vno);
                        const styleKey = `${{radius}}|${{stroke}}|${{fillColor}}|${{fillOpacity}}|${{dashArray}}`;
                        const existing = markers[vno];
                        if (existing) {{
                            const cur = existing.getLatLng();
                            if (cur.lat !== lat || cur.lng !== lon) {{
                                existing.setLatLng([lat, lon]);
                            }}
                            if (existing._bmtcStyleKey !== styleKey) {{
                                existing.setStyle({{
                                    radius, color: stroke, weight: 1.2,
                                    fillColor, fillOpacity,
                                    dashArray: dashArray || null
                                }});
                                existing._bmtcStyleKey = styleKey;
                            }}
                        }} else {{
                            const m = L.circleMarker([lat, lon], {{
                                radius, color: stroke, weight: 1.2,
                                fillColor, fillOpacity,
                                dashArray: dashArray || null
                            }});
                            m._bmtcStyleKey = styleKey;
                            m.addTo(group);
                            markers[vno] = m;
                        }}
                    }}
                    for (const vno of Object.keys(markers)) {{
                        if (!seen.has(vno)) {{
                            group.removeLayer(markers[vno]);
                            delete markers[vno];
                        }}
                    }}
                }})();
            """)

            # Render analytics layers (bus_density / crowding_heatmap / route_segments) in 1 batched JS call
            mode = layer_select.value if bus_toggle.value else "vehicles"
            analytics_circles: list[dict[str, Any]] = []
            analytics_lines: list[dict[str, Any]] = []
            if mode == "bus_density":
                grid: dict[tuple[int, int], int] = defaultdict(int)
                for v in vehicles:
                    if not include_stale_toggle.value and v.get("freshness") == "stale":
                        continue
                    lat, lon = v.get("latitude"), v.get("longitude")
                    if lat is None or lon is None or lat == 0 or lon == 0:
                        continue
                    key = (int(round(float(lat) / 0.008)), int(round(float(lon) / 0.008)))
                    grid[key] += 1
                max_cnt = max(grid.values(), default=1)
                for (gi, gj), cnt in grid.items():
                    intensity = cnt / max_cnt
                    color = "#ef4444" if intensity >= 0.65 else ("#f59e0b" if intensity >= 0.35 else "#38bdf8")
                    analytics_circles.append({
                        "lat": round(gi * 0.008, 5),
                        "lon": round(gj * 0.008, 5),
                        "r": 260 + intensity * 420,
                        "color": color,
                        "op": 0.22 + intensity * 0.45,
                        "label": f"{cnt} unique bus(es) in cell",
                    })
            elif mode == "crowding_heatmap":
                for v in vehicles:
                    if not include_stale_toggle.value and v.get("freshness") == "stale":
                        continue
                    lat, lon = v.get("latitude"), v.get("longitude")
                    if lat is None or lon is None or lat == 0 or lon == 0:
                        continue
                    cs = v.get("crowding_status", "unknown")
                    color = CROWDING_COLORS.get(cs, "#64748b")
                    analytics_circles.append({
                        "lat": float(lat),
                        "lon": float(lon),
                        "r": 320,
                        "color": color,
                        "op": 0.38 if cs != "unknown" else 0.18,
                        "label": f"{v.get('vehicle_number')}: {CROWDING_LABELS.get(cs, 'Unknown')}",
                    })
            elif mode == "route_segments":
                by_rid_crowd: dict[str, Counter] = defaultdict(Counter)
                for v in vehicles:
                    if not include_stale_toggle.value and v.get("freshness") == "stale":
                        continue
                    rid = str(v.get("subscribed_route_id") or "")
                    if rid:
                        by_rid_crowd[rid][v.get("crowding_status", "unknown")] += 1
                for rid, cnts in by_rid_crowd.items():
                    poly = (route_meta.get(rid) or {}).get("polyline_coords") or []
                    if not poly:
                        continue
                    if cnts.get("overcrowded", 0) > 0:
                        color, lbl_c = "#ef4444", "overcrowded"
                    elif cnts.get("standing_only", 0) > 0:
                        color, lbl_c = "#f59e0b", "standing_only"
                    elif cnts.get("seats_available", 0) > 0:
                        color, lbl_c = "#22c55e", "seats_available"
                    else:
                        color, lbl_c = "#64748b", "unknown"
                    tot = sum(cnts.values())
                    analytics_lines.append({
                        "coords": poly,
                        "color": color,
                        "weight": 4 if lbl_c in ("overcrowded", "standing_only") else 2.8,
                        "op": 0.85 if lbl_c != "unknown" else 0.4,
                        "label": f"{route_names.get(rid, rid)} — {tot} bus(es), {lbl_c.replace('_', ' ')}",
                    })
            elif mode == "speed_congestion":
                from operations_analytics import update_and_compute_speeds
                spd_res = update_and_compute_speeds(vehicles)
                spd_colors = {
                    "heavy_congestion": "#ef4444",
                    "slow": "#f59e0b",
                    "free_flow": "#22c55e",
                    "halted": "#64748b",
                    "unknown": "#475569",
                }
                for sv in spd_res.get("vehicles", []):
                    cls = sv["congestion_class"]
                    sp = sv.get("speed_kmh")
                    sp_lbl = f"{sp:.1f} km/h" if sp is not None else cls.replace("_", " ")
                    analytics_circles.append({
                        "lat": sv["latitude"],
                        "lon": sv["longitude"],
                        "r": 240,
                        "color": spd_colors.get(cls, "#64748b"),
                        "op": 0.65 if cls in ("heavy_congestion", "slow", "free_flow") else 0.3,
                        "label": f"{sv['vehicle_number']} ({route_names.get(sv['route_id'], sv['route_id'])}) — {sp_lbl}",
                    })

            ui.run_javascript(f"""
                (() => {{
                    const el = getElement({map_id});
                    if (!el || !el.map) return;
                    const map = el.map;
                    if (!map._bmtcAnalyticsGroup) {{
                        map._bmtcAnalyticsGroup = L.layerGroup().addTo(map);
                    }}
                    const ag = map._bmtcAnalyticsGroup;
                    ag.clearLayers();
                    const circles = {json.dumps(analytics_circles)};
                    const lines = {json.dumps(analytics_lines)};
                    for (const c of circles) {{
                        L.circle([c.lat, c.lon], {{
                            radius: c.r, stroke: false,
                            fillColor: c.color, fillOpacity: c.op
                        }}).bindTooltip(c.label).addTo(ag);
                    }}
                    for (const l of lines) {{
                        L.polyline(l.coords, {{
                            color: l.color, weight: l.weight, opacity: l.op
                        }}).bindTooltip(l.label).addTo(ag);
                    }}
                }})();
            """)

            # Vehicle table
            q = (search_input.value or "").strip().lower()
            filtered = [
                v for v in vehicles
                if not q
                or q in str(v.get("vehicle_number") or "").lower()
                or q in str(v.get("subscribed_route_id") or "").lower()
                or q in str(v.get("route_label") or "").lower()
            ]
            veh_table.rows = filtered
            veh_table.update()

            # Crowding chart + bars
            c_counts = Counter(v.get("crowding_status", "unknown") for v in vehicles)
            total = len(vehicles) or 1
            chart_data = [
                {
                    "name": CROWDING_LABELS[k],
                    "value": c_counts.get(k, 0),
                    "itemStyle": {"color": CROWDING_COLORS[k]},
                }
                for k in ("seats_available", "standing_only", "overcrowded", "unknown")
                if c_counts.get(k, 0) > 0
            ]
            crowd_chart.options["series"][0]["data"] = chart_data
            crowd_chart.update()

            crowd_bars.clear()
            with crowd_bars:
                for k in ("seats_available", "standing_only", "overcrowded", "unknown"):
                    cnt = c_counts.get(k, 0)
                    pct = (cnt / total) * 100 if vehicles else 0.0
                    with ui.row().classes("w-full justify-between text-xs"):
                        ui.label(CROWDING_LABELS[k]).classes("text-slate-300")
                        ui.label(f"{cnt} ({pct:.1f}%)").classes("font-mono text-slate-200")

            # Route analytics & zero-obs list
            route_crowd_table.rows = snap["route_stats"]
            route_crowd_table.update()
            route_analytics_table.rows = snap["route_stats"]
            route_analytics_table.update()

            zero_routes_col.clear()
            with zero_routes_col:
                if not snap["zero_obs_routes"]:
                    ui.label("All configured routes have live observations.").classes("text-emerald-400")
                else:
                    for zr in snap["zero_obs_routes"]:
                        with ui.row().classes("w-full justify-between border-b border-slate-800/60 py-1"):
                            ui.label(zr["route_name"]).classes("text-slate-300")
                            ui.label(zr["route_id"]).classes("font-mono text-slate-500")

            # System health panel
            health_panel.clear()
            with health_panel:
                h_items = [
                    ("API Status", h.get("api_status")),
                    ("Collector Process", h.get("collector_process_status")),
                    ("Active Data Source", h.get("data_source")),
                    ("Collector Heartbeat", h.get("collector_heartbeat_at")),
                    ("Last Telemetry TS", h.get("last_telemetry_timestamp")),
                    ("Last Crowding Resp", h.get("last_crowding_response_timestamp")),
                    ("Last Crowding Freshness", h.get("last_crowding_freshness")),
                    ("Last Checkpoint", h.get("last_successful_checkpoint")),
                    ("Subscribed Routes", h.get("subscribed_route_count")),
                    ("Reconnect Count", h.get("reconnect_count")),
                    ("API Failure Count", h.get("api_failure_count")),
                    ("Out-of-Order Rejected", h.get("out_of_order_rejected")),
                ]
                for k, val in h_items:
                    with ui.row().classes("w-full justify-between border-b border-slate-800/70 py-1"):
                        ui.label(k).classes("text-slate-400")
                        ui.label(str(val) if val is not None else "—").classes("font-mono text-slate-100")

            # Validation metrics panel
            metrics_panel.clear()
            live_m = metrics.get("live_telemetry") or {}
            crowd_m = metrics.get("crowding") or {}
            fresh_m = live_m.get("freshness_counts") or {}
            with metrics_panel:
                m_items = [
                    ("Latest Validation Run", metrics.get("latest_run_tag")),
                    ("Messages Received", live_m.get("total_messages_received")),
                    ("Parsed Observations", live_m.get("observations_after_dedup")),
                    ("Fresh / Delayed / Stale", f"{fresh_m.get('fresh', 0)} / {fresh_m.get('delayed', 0)} / {fresh_m.get('stale', 0)}"),
                    ("Crowding Batches Sent", crowd_m.get("batches_sent")),
                    ("Crowding Batches Failed", crowd_m.get("batches_failed")),
                    ("Crowding Retries", crowd_m.get("total_retries")),
                    ("Unknown Crowding Obs", crowd_m.get("unknown_statuses")),
                ]
                for k, val in m_items:
                    with ui.row().classes("w-full justify-between border-b border-slate-800/70 py-1"):
                        ui.label(k).classes("text-slate-400")
                        ui.label(str(val) if val is not None else "—").classes("font-mono text-slate-100")

            if selected_vno["value"]:
                render_vehicle_detail(selected_vno["value"])

        def render_train_detail(train_id: Optional[str]) -> None:
            veh_panel.clear()
            with veh_panel:
                tr = latest_trains_cache.get(train_id) if train_id else None
                if not tr:
                    ui.label("Click any bus or Metro train marker on the map to inspect details.").classes("text-slate-400")
                    return
                clear_route_overlay()
                with ui.row().classes("w-full items-center justify-between mb-1"):
                    ui.label(str(tr.get("train_id"))).classes("text-sm font-bold font-mono").style(f"color:{tr.get('line_color', '#a855f7')}")
                    ui.button("Clear", on_click=lambda: (selected_vno.__setitem__("value", None), render_vehicle_detail(None))).props("flat dense size=xs color=grey")
                items = [
                    ("Type", "Namma Metro Train"),
                    ("Line", tr.get("line_id")),
                    ("Origin", tr.get("origin")),
                    ("Destination", tr.get("destination")),
                    ("Current Station", tr.get("current_station")),
                    ("Next Station", tr.get("next_station")),
                    ("Progress to Next", f"{tr.get('progress_pct')}%"),
                    ("Movement Status", tr.get("status")),
                    ("Data Source", "Schedule-based simulation (Not Live GPS)"),
                    ("Simulation Time", tr.get("simulation_timestamp")),
                ]
                for k, val in items:
                    with ui.row().classes("w-full justify-between border-b border-slate-800/70 py-1"):
                        ui.label(k).classes("text-slate-400")
                        ui.label(str(val) if val is not None else "—").classes("font-mono text-slate-100 text-right")

        def on_map_click(e) -> None:
            latlng = (e.args or {}).get("latlng") or {}
            clat, clon = latlng.get("lat"), latlng.get("lng")
            if clat is None or clon is None:
                return
            best_kind = None
            best_id = None
            best_dist = 0.015  # ~1.5 km click tolerance
            if bus_toggle.value:
                for vn, v in latest_cache.items():
                    vlat, vlon = v.get("latitude"), v.get("longitude")
                    if vlat is None or vlon is None:
                        continue
                    d = ((float(vlat) - float(clat)) ** 2 + (float(vlon) - float(clon)) ** 2) ** 0.5
                    if d < best_dist:
                        best_dist = d
                        best_id = vn
                        best_kind = "bus"
            if trains_toggle.value:
                for tid, tr in latest_trains_cache.items():
                    tlat, tlon = tr.get("latitude"), tr.get("longitude")
                    if tlat is None or tlon is None:
                        continue
                    d = ((float(tlat) - float(clat)) ** 2 + (float(tlon) - float(clon)) ** 2) ** 0.5
                    if d < best_dist:
                        best_dist = d
                        best_id = tid
                        best_kind = "train"
            if best_kind == "train" and best_id:
                selected_vno["value"] = best_id
                render_train_detail(best_id)
            elif best_kind == "bus" and best_id:
                selected_vno["value"] = best_id
                render_vehicle_detail(best_id)

        def refresh_temporal() -> None:
            th = ga.compute_temporal_heatmap(
                metric=temporal_metric.value or "overcrowded",
                top_n_routes=12,
                route_names=route_names,
            )
            temporal_chart.options["xAxis"]["data"] = th["hours"]
            temporal_chart.options["yAxis"]["data"] = th["routes"]
            temporal_chart.options["series"][0]["data"] = th["data"]
            temporal_chart.update()
            tm = th.get("meta", {})
            temporal_meta_lbl.set_text(
                f"Historical cache: {tm.get('total_dedup_observations', 0):,} dedup obs · "
                f"{tm.get('unique_vehicles', 0)} vehicles · dates={tm.get('dates_ist', [])} · hours_ist={tm.get('hours_ist', [])}"
            )

        def refresh_metro_layer() -> None:
            for layer in metro_overlay_layers:
                try:
                    lmap.remove_layer(layer)
                except Exception:
                    pass
            metro_overlay_layers.clear()
            if not metro_toggle.value:
                return
            for sh in metro_net.get("shapes", []):
                coords = sh.get("coords") or []
                if coords:
                    line = lmap.generic_layer(
                        name="polyline",
                        args=[coords, {"color": sh.get("color") or "#a855f7", "weight": 4, "opacity": 0.9}],
                    )
                    metro_overlay_layers.append(line)
            for st in metro_net.get("stations", []):
                lat, lon = st.get("latitude"), st.get("longitude")
                if lat is None or lon is None:
                    continue
                is_ic = bool(st.get("is_interchange"))
                dot = lmap.generic_layer(
                    name="circleMarker",
                    args=[
                        [lat, lon],
                        {
                            "radius": 6 if is_ic else 3.2,
                            "color": "#ffffff",
                            "weight": 2.0 if is_ic else 1.0,
                            "fillColor": "#0f172a" if is_ic else "#e2e8f0",
                            "fillOpacity": 1.0,
                        },
                    ],
                )
                metro_overlay_layers.append(dot)

        def refresh_trains_layer() -> None:
            for layer in train_sim_layers:
                try:
                    lmap.remove_layer(layer)
                except Exception:
                    pass
            train_sim_layers.clear()
            if not trains_toggle.value:
                return
            sim_trains = metro_simulation.simulate_trains()
            latest_trains_cache.clear()
            for tr in sim_trains:
                if tr.get("train_id"):
                    latest_trains_cache[tr["train_id"]] = tr
                lat, lon = tr.get("latitude"), tr.get("longitude")
                if lat is None or lon is None:
                    continue
                marker = lmap.generic_layer(
                    name="circleMarker",
                    args=[
                        [lat, lon],
                        {
                            "radius": 6.5,
                            "color": "#ffffff",
                            "weight": 2.2,
                            "fillColor": tr.get("line_color") or "#a855f7",
                            "fillOpacity": 1.0,
                        },
                    ],
                )
                train_sim_layers.append(marker)
            map_notice.set_text(
                f"{metro_simulation.DISCLAIMER} ({len(sim_trains)} trains on PURPLE/GREEN/YELLOW)"
            )

        def _clear_all_selection() -> None:
            selected_vno["value"] = None
            solo_toggle.value = False
            clear_route_overlay()
            _jp_clear_map()
            render_vehicle_detail(None)
            refresh()

        clear_sel_btn.on("click", _clear_all_selection)
        solo_toggle.on("update:model-value", lambda _: refresh())
        lmap.on("map-click", on_map_click)
        bus_toggle.on("update:model-value", lambda _: refresh())
        metro_toggle.on("update:model-value", lambda _: refresh_metro_layer())
        trains_toggle.on("update:model-value", lambda _: refresh_trains_layer())
        layer_select.on("update:model-value", lambda _: refresh())
        window_select.on("update:model-value", lambda _: refresh())
        include_stale_toggle.on("update:model-value", lambda _: refresh())
        temporal_metric.on("update:model-value", lambda _: refresh_temporal())
        route_filter.on("update:model-value", lambda _: refresh())
        search_input.on("update:model-value", lambda _: refresh())
        veh_table.on("rowClick", lambda e: (selected_vno.__setitem__("value", e.args[1].get("vehicle_number")), render_vehicle_detail(selected_vno["value"])))

        refresh()
        refresh_temporal()
        ui.timer(10.0, lambda: (refresh(), refresh_trains_layer()))

    ui.run_with(app, title="Bengaluru Transit Intelligence", dark=True)
