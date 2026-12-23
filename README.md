# Bengaluru Multimodal Transport Intelligence Platform

Real-time **BMTC bus tracking**, **passenger crowding analytics**, **Namma Metro integration**, **network & corridor intelligence**, and **multimodal journey planning** for Bengaluru — built with Python, FastAPI, NiceGUI, and Leaflet.

**Live Demo:** https://bengaluru-multimodal-transport.onrender.com/

![Live Fleet Map — 1,114+ Active BMTC Buses](docs/screenshots/live_fleet_map.jpg)

## Highlights

- **385 Live BMTC Routes:** Covers major radial & ring corridors (Airport, ORR, Western ORR, Mysuru Rd, Kanakapura Rd, Bannerghatta Rd, OMR, Hennur, Electronic City) — **1,165 active vehicles** / **211 active routes** observed during evening peak.
- **High-Performance Map UI:** Dark-mode Leaflet map with `preferCanvas: True` and **single batched JS marker diffing** (`map._bmtcBusMarkers`) for smooth rendering at 1,000+ buses.
- **Multimodal Journey Planner (`src/journey_planner.py` + `src/planner_api.py`):** A*-accelerated routing over `10,537` nodes (`10,449` BMTC + `88` Metro) and `264,703` directed edges (`1,524` ≤500 m walk transfers) with **Show on Map** & **Clear Journey** Leaflet overlays.
- **Namma Metro Integration:**
  - Static network from `Vonter/bmrcl-gtfs` (`b5c5a69`, ODbL-1.0): 4 lines (`PURPLE`, `GREEN`, `YELLOW`, `PINK`), 88 stations, 3 interchanges, 4,641 shape points.
  - **252 visually verified official BMRCL timetable records** (`PURPLE`, `GREEN`, `YELLOW`; `PINK` explicitly unavailable).
  - IST schedule engine (`Asia/Kolkata`) + **schedule-based train simulation** (clearly labelled — not live BMRCL GPS).
- **Network & Historical Analytics (`src/network_analytics.py` + `src/historical_data_pipeline.py`):**
  - Route aggregation & rankings, BMTC–Metro proximity connectivity (`300 m / 500 m`), shared-corridor overlap (`2,252` shared stop-segments), and cached historical summaries (`375,315` cleaned GPS rows, `59,849` crowding rows).
  - Baseline hierarchical historical-median travel-time estimator (`src/travel_time_estimator.py`: `0.81 min` MAE on chronological 70/30 split).

![Historical Hour-of-Day × Route Heatmap](docs/screenshots/temporal_heatmap.jpg)

![Multimodal Journey Planner — Majestic to Konanakunte Cross](docs/screenshots/journey_planner.jpg)

![Crowding Analytics](docs/screenshots/crowding_analytics.jpg)

![Route Analytics](docs/screenshots/route_analytics.jpg)

## Map Modes & Thresholds

### 1. Vehicles Mode (`live_fleet_map.jpg`)
- **GPS Freshness:** `fresh` (white ring, age `0–60 s`) · `delayed` (yellow ring, `60–180 s`) · `stale` (dashed grey ring, `> 180 s`, hidden unless **Stale** toggle is ON)
- **Crowding Fill:** Green (`seats_available`) · Amber (`standing_only`) · Red (`overcrowded`, raw status `2 / 5`) · Grey (`unknown`, raw status `-1` or missing)

### 2. Bus Density Heatmap
- Aggregates **unique deduplicated buses** into `~0.008°` (~880 m) geographic grid cells.
- **Intensity thresholds** (`cell_count / max_cell_count`):
  - **Low (`< 0.35`):** Blue (`#38bdf8`)
  - **Medium (`0.35 – 0.65`):** Amber (`#f59e0b`)
  - **High (`>= 0.65`):** Red (`#ef4444`)

![Bus Density Heatmap](docs/screenshots/bus_density_heatmap.jpg)

### 3. Crowding Heatmap
- Renders `320 m` radial crowding zones at each active vehicle's latest GPS coordinate.
- **Colors:** Green (`seats_available`, opacity `0.38`) · Amber (`standing_only`, `0.38`) · Red (`overcrowded`, `0.38`) · Grey (`unknown`, `0.18`).

![Crowding Heatmap](docs/screenshots/crowding_heatmap.jpg)

### 4. Route Segments
- Draws decoded BMTC polylines for all routes with active observations, colored by **worst observed crowding** on that route:
  - **Red (`weight 4`):** `>= 1` overcrowded bus observed
  - **Amber (`weight 4`):** `>= 1` standing-only bus observed (none overcrowded)
  - **Green (`weight 2.8`):** `>= 1` seats-available bus observed
  - **Grey (`weight 2.8`, opacity `0.4`):** Only `unknown` crowding observations

![Route Segments](docs/screenshots/route_segments.jpg)

### 5. Speed / Congestion
- EMA-smoothed live speed computed from consecutive GPS fixes per vehicle (`dt` `5–600 s`, max `140 km/h`).
- **Thresholds:** Red `< 10 km/h` (heavy congestion) · Amber `10–20 km/h` (slow) · Green `>= 20 km/h` (free-flow) · Slate (`halted` / warming up).

![Speed / Congestion](docs/screenshots/speed_congestion.jpg)

## Architecture

```text
BMTC Socket.IO ──┐
                 ├──► collect_combined.py ──► live_state.json (atomic IPC)
Crowding API  ───┘         │                       │
                           ▼                       ▼
                    Parquet Checkpoints       FastAPI (src/api.py)
                     (every 5 min)            ├─ Metro Router (src/metro_api.py)
                           │                  ├─ Planner Router (src/planner_api.py)
                           ▼                  └─ Network Analytics (src/network_analytics.py)
                historical_data_pipeline.py        │
                           │                       ▼
                           ▼               NiceGUI + Leaflet Dashboard
                gps_clean / crowding_clean      (src/dashboard.py)
```

> Two virtual environments are used locally because `nicegui==3.6.1` requires `python-socketio>=5`, while BMTC's Socket.IO server requires `python-socketio<5`.

## API Endpoints

### BMTC Live
- `GET /api/health`, `/api/vehicles`, `/api/vehicles/{vehicle_number}`, `/api/crowding`, `/api/metrics`

### Network & Historical Analytics
- `GET /api/analytics/routes`, `/api/analytics/routes/{route_id}`
- `GET /api/analytics/metro-connectivity`
- `GET /api/analytics/corridors`
- `GET /api/analytics/historical`

### Namma Metro
- `GET /api/metro/lines`, `/api/metro/lines/{line_id}`, `/api/metro/stations`, `/api/metro/interchanges`, `/api/metro/network`
- `GET /api/metro/timetable`, `/api/metro/timetable/metadata`
- `GET /api/metro/service/current`, `/api/metro/service/{line_id}`, `/api/metro/service/{line_id}/schedule`
- `GET /api/metro/simulated-trains`, `/api/metro/simulated-trains/{train_id}`, `/api/metro/simulation/metadata`

### Multimodal Journey Planner
- `GET /api/planner/metadata`
- `GET /api/planner/search?q=majestic&limit=15&mode=ALL|BMTC|METRO`
- `GET /api/planner/route?origin_mode=BMTC&origin_id=...&dest_mode=METRO&dest_id=...`

## Quick Start

```bash
# 1. Start the 385-route live collector (.venv-collector)
.venv-collector/bin/python src/collect_combined.py \
  --routes $(.venv-collector/bin/python -c "import json; print(' '.join(json.load(open('data/config/pilot_300_routes.json'))['routes']))") \
  --duration 0 --poll-interval 60 --min-vehicle-interval 120 --checkpoint-interval 300

# 2. Start FastAPI + NiceGUI Dashboard (.venv)
PYTHONPATH=src .venv/bin/uvicorn api:app --host 127.0.0.1 --port 8000
```

Open **http://127.0.0.1:8000** (or Swagger docs at **http://127.0.0.1:8000/docs**).

## Data Transparency & Limitations

- **BMTC GPS & Crowding:** Live observations with independent freshness. Missing or `-1` crowding is always preserved as `unknown` (never assumed to be available seats).
- **Namma Metro Trains:** No public live BMRCL train GPS feed exists; moving train markers are **schedule-based simulations** driven by official BMRCL frequency tables.
- **Pink Line:** Network geometry is present; timetable and simulation are explicitly marked unavailable.
- **Journey Durations & Walks:** Static network estimates and straight-line proximity transfers (`<= 500 m` with detour factor) — not guaranteed live bus ETAs or verified pedestrian paths.

## Attribution & Licence

- BMTC API reference and static transit data foundations credited to [`Vonter/open-bmtc-2.0`](https://github.com/Vonter/open-bmtc-2.0).
- Namma Metro static GTFS data sourced from [`Vonter/bmrcl-gtfs`](https://github.com/Vonter/bmrcl-gtfs) (commit `b5c5a69`), licensed under **ODbL-1.0**.
- Official Metro timetable records extracted from images published by BMRCL (`bmrc.co.in/metro-timings/`).
