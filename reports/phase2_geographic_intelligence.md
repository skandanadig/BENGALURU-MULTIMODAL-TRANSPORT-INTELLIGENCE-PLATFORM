# Phase 2 Report — Geographic Intelligence & Advanced Transit Heatmaps

**Date:** 2026-12-22 IST  
**Baseline commit:** `04d725d` (Phase 1 crowding freshness fix)

---

## 1. Data Sources Audited
- **Live GPS Parquet (`data/processed/live_positions/`):** **9 files**, `78,975` total rows (consistent 19-column schema), up to `375` unique buses.
- **Crowding Parquet (`data/processed/crowding_observations/`):** **7 files**, `8,317` total rows (consistent 9-column schema), up to `375` unique buses.
- **Live state (`data/processed/live_state.json`):** Real-time snapshot updated every ~2s by collector.

---

## 2. Analytical Engine (`src/geo_analytics.py`)
1. **Bus Density Heatmap (`compute_bus_density_grid`):**
   - Aggregates **unique vehicles** (1 latest GPS position per `vehicle_number`) into `0.006°` (~660 m) grid cells over configurable time windows (`5`, `15`, `30`, `60 min`).
   - Excludes stale GPS by default. Verified: `300` eligible unique buses → `174` cells (`10` stale excluded, `67` outside 15m window).
2. **Passenger Crowding Heatmap (`compute_crowding_heatmap_points`):**
   - Independent of bus density; uses actual crowding observations.
   - Excludes stale crowding by default (toggleable), keeps `unknown` separate.
   - Verified: `285` contributing vehicles (`92` stale excluded; `243` fresh + `42` delayed; `56` `unknown`).
3. **Route-Segment Crowding (`compute_route_segments`):**
   - Splits decoded polyline into `12` segments, projects vehicles onto nearest segment (`0.015°` tolerance).
   - Unsampled segments explicitly marked `insufficient_data`.
   - Verified (`WflFF29b`): `12` segments, `9` sampled, `4` `insufficient_data`.
4. **Temporal Hour-of-Day (IST) × Route Heatmap (`compute_temporal_heatmap`):**
   - Converts UTC timestamps to **IST (`UTC+05:30`)**, deduplicates on `(vehicle_number, observed_at)`, caches historical Parquet reads in memory.
   - Excludes `unknown` from proportion denominators while reporting counts separately.
   - Verified: **`8,312` dedup observations**, **`407` unique vehicles**, `5` IST hours (`00:00`, `09:00`, `10:00`, `22:00`, `23:00` IST) across `2` dates (`2026-12-21`, `2026-12-22`).

---

## 3. Files Created / Modified
- **Created:** `src/geo_analytics.py`
- **Modified:** `src/dashboard.py` (map layer selector: `Vehicles`, `Bus Density Heatmap`, `Crowding Heatmap`, `Route Segments`; time window selector; stale toggle; temporal heatmap hook)
- **Created:** `reports/phase2_geographic_intelligence.md`

No changes were made to `collect_combined.py`, `collect_live_socket.py`, `collect_crowding.py`, `live_state.py`, `api.py`, or `pilot_40_routes.json`.
