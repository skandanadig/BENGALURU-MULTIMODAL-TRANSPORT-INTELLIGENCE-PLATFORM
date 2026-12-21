"""Dark-themed BMTC Live Monitoring Dashboard built with NiceGUI.

Integrated directly into the existing FastAPI app via `ui.run_with(app)`.
Reuses backend data-access functions from `src/api.py` (no self-HTTP calls,
no duplicated Parquet/freshness logic).
"""
from datetime import datetime, timezone
from typing import Any, Optional

from nicegui import ui

import api as backend

CROWDING_COLORS = {
    "seats_available": "#22c55e",  # green
    "standing_only": "#f97316",    # orange
    "overcrowded": "#ef4444",      # red
    "unknown": "#94a3b8",          # grey
}

CROWDING_LABELS = {
    "seats_available": "Seats available",
    "standing_only": "Standing only",
    "overcrowded": "Overcrowded",
    "unknown": "Unknown",
}

BENGALURU_CENTER = (12.9716, 77.5946)


def _fetch_snapshot() -> dict[str, Any]:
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
        c = crowding_by_vno.get(vno) or {}
        merged.append({
            **v,
            "crowding_status": c.get("crowding_status") or "unknown",
            "crowding_status_raw": c.get("crowding_status_raw"),
            "crowding_observed_at": c.get("observed_at"),
            "crowding_freshness": c.get("crowding_freshness") or "unknown",
        })

    return {
        "health": health,
        "vehicles": merged,
        "metrics": metrics,
        "refreshed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }


def register_dashboard(app) -> None:
    @ui.page("/")
    def dashboard_page() -> None:
        ui.dark_mode().enable()
        ui.add_head_html(
            """
            <style>
              body { background-color: #0b1120; color: #e2e8f0; }
              .ops-card {
                background: #111827;
                border: 1px solid #1e293b;
                border-radius: 12px;
                padding: 14px 16px;
              }
              .ops-label { color: #94a3b8; font-size: 12px; text-transform: uppercase; letter-spacing: 0.04em; }
              .ops-value { color: #f8fafc; font-size: 24px; font-weight: 700; margin-top: 2px; }
              .ops-sub { color: #64748b; font-size: 11px; margin-top: 2px; }
            </style>
            """
        )

        selected_vno: dict[str, Any] = {"value": None}
        marker_layers: list[Any] = []

        # --- Header ---
        with ui.row().classes("w-full items-center justify-between px-6 py-4 border-b border-slate-800 bg-slate-950"):
            with ui.column().classes("gap-0"):
                ui.label("Bengaluru Multimodal Transport Intelligence Platform").classes("text-lg font-bold text-slate-100")
                ui.label("BMTC Live Monitor — Read-only operations view over Parquet telemetry").classes("text-xs text-slate-400")
            with ui.row().classes("items-center gap-3"):
                api_badge = ui.badge("API: checking", color="grey").classes("px-3 py-1 text-xs")
                last_update_lbl = ui.label("Last update: —").classes("text-xs text-slate-400")

        # --- Body ---
        with ui.column().classes("w-full max-w-[1600px] mx-auto p-6 gap-5"):
            # Summary cards
            with ui.grid(columns=5).classes("w-full gap-4"):
                with ui.column().classes("ops-card"):
                    ui.label("Active Vehicles").classes("ops-label")
                    card_active = ui.label("—").classes("ops-value")
                    ui.label("Unique vNos in latest run").classes("ops-sub")
                with ui.column().classes("ops-card"):
                    ui.label("Known Crowding").classes("ops-label")
                    card_known = ui.label("—").classes("ops-value")
                    ui.label("Excluding status -1 / unknown").classes("ops-sub")
                with ui.column().classes("ops-card"):
                    ui.label("Subscribed Routes").classes("ops-label")
                    card_routes = ui.label("—").classes("ops-value")
                    ui.label("Configured Socket.IO refs").classes("ops-sub")
                with ui.column().classes("ops-card"):
                    ui.label("Fresh GPS Obs").classes("ops-label")
                    card_fresh = ui.label("—").classes("ops-value")
                    ui.label("Telemetry age 0–60s").classes("ops-sub")
                with ui.column().classes("ops-card"):
                    ui.label("Collector Status").classes("ops-label")
                    card_collector = ui.label("—").classes("text-sm font-semibold text-amber-400 mt-2")
                    card_data_avail = ui.label("—").classes("ops-sub")

            # Main row: Map (left) + Vehicle Info & Crowding Analytics (right)
            with ui.row().classes("w-full gap-5 items-start no-wrap"):
                with ui.column().classes("ops-card flex-grow gap-2").style("min-width: 60%"):
                    with ui.row().classes("w-full items-center justify-between"):
                        ui.label("Live Bengaluru Map (BMTC GPS Positions)").classes("text-sm font-semibold text-slate-200")
                        with ui.row().classes("gap-3 text-xs text-slate-400"):
                            ui.label("● Seats available").style("color:#22c55e")
                            ui.label("● Standing only").style("color:#f97316")
                            ui.label("● Overcrowded").style("color:#ef4444")
                            ui.label("● Unknown").style("color:#94a3b8")
                    lmap = ui.leaflet(center=BENGALURU_CENTER, zoom=11).classes("w-full rounded-lg").style("height: 460px")
                    map_empty_lbl = ui.label("").classes("text-xs text-amber-400")

                with ui.column().classes("gap-4").style("width: 38%; min-width: 320px"):
                    # Vehicle detail panel
                    with ui.column().classes("ops-card w-full gap-1"):
                        ui.label("Selected Vehicle Details").classes("text-sm font-semibold text-slate-200 mb-1")
                        veh_panel = ui.column().classes("w-full gap-1 text-xs text-slate-300")
                        with veh_panel:
                            ui.label("Click a map marker or table row to inspect a vehicle.").classes("text-slate-400")

                    # Crowding analytics
                    with ui.column().classes("ops-card w-full gap-2"):
                        ui.label("Crowding Distribution (Collected Observations)").classes("text-sm font-semibold text-slate-200")
                        ui.label("Represents collected observations in the latest run, not the full BMTC fleet.").classes("text-xs text-slate-500")
                        crowd_stats_col = ui.column().classes("w-full gap-2")

            # Bottom row: Recent Observations table + System Health
            with ui.row().classes("w-full gap-5 items-start no-wrap"):
                with ui.column().classes("ops-card flex-grow gap-2").style("min-width: 65%"):
                    with ui.row().classes("w-full items-center justify-between"):
                        ui.label("Recent Vehicle Observations").classes("text-sm font-semibold text-slate-200")
                        filter_input = ui.input(placeholder="Filter by vehicle or route...").props("dense outlined dark").classes("w-64")
                    columns = [
                        {"name": "vehicle_number", "label": "Vehicle", "field": "vehicle_number", "sortable": True},
                        {"name": "subscribed_route_id", "label": "Route ID", "field": "subscribed_route_id", "sortable": True},
                        {"name": "crowding_status", "label": "Crowding", "field": "crowding_status", "sortable": True},
                        {"name": "telemetry_timestamp", "label": "Telemetry (UTC)", "field": "telemetry_timestamp", "sortable": True},
                        {"name": "freshness", "label": "GPS Freshness", "field": "freshness", "sortable": True},
                        {"name": "crowding_freshness", "label": "Crowding Freshness", "field": "crowding_freshness", "sortable": True},
                    ]
                    table = ui.table(columns=columns, rows=[], row_key="vehicle_number", pagination=8).classes("w-full")

                with ui.column().classes("ops-card gap-1").style("width: 33%; min-width: 280px"):
                    ui.label("System Health").classes("text-sm font-semibold text-slate-200 mb-1")
                    health_col = ui.column().classes("w-full gap-1 text-xs text-slate-300")

        latest_vehicles_cache: dict[str, dict[str, Any]] = {}

        def render_vehicle_detail(vno: Optional[str]) -> None:
            veh_panel.clear()
            with veh_panel:
                v = latest_vehicles_cache.get(vno) if vno else None
                if not v:
                    ui.label("Click a map marker or table row to inspect a vehicle.").classes("text-slate-400")
                    return
                fields = [
                    ("Registration", v.get("vehicle_number")),
                    ("Subscribed Route ID", v.get("subscribed_route_id")),
                    ("Latitude / Longitude", f"{v.get('latitude')}, {v.get('longitude')}"),
                    ("Bearing", f"{v.get('bearing')}°" if v.get("bearing") is not None else "—"),
                    ("ETA (next stop)", f"{v.get('eta_seconds')} s" if v.get("eta_seconds") is not None else "—"),
                    ("GPS Freshness", v.get("freshness")),
                    ("Crowding Status", f"{CROWDING_LABELS.get(v.get('crowding_status'), 'Unknown')} (raw: {v.get('crowding_status_raw')})"),
                    ("Crowding Freshness", v.get("crowding_freshness")),
                    ("Telemetry Timestamp", v.get("telemetry_timestamp")),
                ]
                for k, val in fields:
                    with ui.row().classes("w-full justify-between border-b border-slate-800/60 py-1"):
                        ui.label(k).classes("text-slate-400")
                        ui.label(str(val) if val is not None else "—").classes("font-mono text-slate-100")

        def refresh() -> None:
            try:
                snap = _fetch_snapshot()
            except Exception as exc:
                api_badge.set_text("API: error")
                api_badge.props("color=negative")
                map_empty_lbl.set_text(f"Backend read error: {exc}")
                return

            h = snap["health"]
            vehicles = snap["vehicles"]
            metrics = snap["metrics"]
            latest_vehicles_cache.clear()
            for v in vehicles:
                if v.get("vehicle_number"):
                    latest_vehicles_cache[v["vehicle_number"]] = v

            api_badge.set_text("API: online")
            api_badge.props("color=positive")
            last_update_lbl.set_text(f"Last refresh: {snap['refreshed_at']}")

            known_cnt = sum(1 for v in vehicles if v.get("crowding_status") != "unknown")
            fresh_obs = (metrics.get("live_telemetry") or {}).get("freshness_counts", {}).get("fresh", 0)

            card_active.set_text(str(len(vehicles)))
            card_known.set_text(str(known_cnt))
            card_routes.set_text(str(h.get("subscribed_route_count") or 0))
            card_fresh.set_text(str(fresh_obs))
            card_collector.set_text(str(h.get("collector_process_status", "unknown")).replace("_", " "))
            card_data_avail.set_text(f"Data available: {h.get('data_available')}")

            # Map markers
            for layer in marker_layers:
                try:
                    lmap.remove_layer(layer)
                except Exception:
                    pass
            marker_layers.clear()

            if not vehicles:
                map_empty_lbl.set_text("No vehicle telemetry found in data/processed/live_positions/.")
            else:
                map_empty_lbl.set_text("")
                for v in vehicles:
                    lat, lon = v.get("latitude"), v.get("longitude")
                    if lat is None or lon is None:
                        continue
                    c_status = v.get("crowding_status", "unknown")
                    color = CROWDING_COLORS.get(c_status, "#94a3b8")
                    is_stale = v.get("freshness") == "stale"
                    vno = v.get("vehicle_number")
                    marker = lmap.generic_layer(
                        name="circleMarker",
                        args=[
                            [lat, lon],
                            {
                                "radius": 7,
                                "color": "#f8fafc" if not is_stale else "#475569",
                                "weight": 1.5,
                                "fillColor": color,
                                "fillOpacity": 0.9 if not is_stale else 0.35,
                                "dashArray": "3 3" if is_stale else None,
                            },
                        ],
                    )
                    marker_layers.append(marker)

            # Crowding analytics
            crowd_stats_col.clear()
            total = len(vehicles) or 1
            counts = {k: 0 for k in ("seats_available", "standing_only", "overcrowded", "unknown")}
            for v in vehicles:
                cs = v.get("crowding_status", "unknown")
                counts[cs] = counts.get(cs, 0) + 1
            with crowd_stats_col:
                for key in ("seats_available", "standing_only", "overcrowded", "unknown"):
                    cnt = counts[key]
                    pct = (cnt / total) * 100 if vehicles else 0.0
                    color = CROWDING_COLORS[key]
                    with ui.column().classes("w-full gap-0"):
                        with ui.row().classes("w-full justify-between text-xs"):
                            ui.label(CROWDING_LABELS[key]).classes("text-slate-300")
                            ui.label(f"{cnt} ({pct:.1f}%)").classes("font-mono text-slate-200")
                        ui.linear_progress(value=pct / 100.0, show_value=False).props(f'color="{color}" rounded size="6px"')

            # Table with filter
            q = (filter_input.value or "").strip().lower()
            filtered = [
                v for v in vehicles
                if not q
                or q in str(v.get("vehicle_number") or "").lower()
                or q in str(v.get("subscribed_route_id") or "").lower()
            ]
            table.rows = filtered
            table.update()

            # System health panel
            health_col.clear()
            with health_col:
                h_fields = [
                    ("API Availability", h.get("api_status")),
                    ("Collector Process", h.get("collector_process_status")),
                    ("Last Telemetry", h.get("last_telemetry_timestamp")),
                    ("Last Crowding Resp", h.get("last_crowding_response_timestamp")),
                    ("Last Checkpoint", h.get("last_successful_checkpoint")),
                    ("Subscribed Routes", h.get("subscribed_route_count")),
                    ("Reconnect Count", h.get("reconnect_count")),
                    ("API Failure Count", h.get("api_failure_count")),
                ]
                for k, val in h_fields:
                    with ui.row().classes("w-full justify-between border-b border-slate-800/60 py-1"):
                        ui.label(k).classes("text-slate-400")
                        ui.label(str(val) if val is not None else "—").classes("font-mono text-slate-100")

            if selected_vno["value"]:
                render_vehicle_detail(selected_vno["value"])

        filter_input.on("update:model-value", lambda _: refresh())
        table.on("rowClick", lambda e: (selected_vno.__setitem__("value", e.args[1].get("vehicle_number")), render_vehicle_detail(selected_vno["value"])))

        refresh()
        ui.timer(4.0, refresh)

    ui.run_with(app, title="BMTC Live Monitor", dark=True)
