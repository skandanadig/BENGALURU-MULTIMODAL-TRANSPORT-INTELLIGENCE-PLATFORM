# Bengaluru Multimodal Transport Intelligence Platform

Real-time **BMTC bus tracking**, **passenger crowding analytics**, **Namma Metro integration**, and **multimodal journey planning** for Bengaluru — built with Python, FastAPI, NiceGUI, and Leaflet.

![Live Fleet Map](docs/screenshots/live_fleet_map.jpg)

## Highlights

- **385 Live BMTC Routes:** Expanded from an 8-route pilot → 40 → 100 → **385 unique route IDs** covering major radial and ring corridors (Airport, ORR, Western ORR, Mysuru Rd, Kanakapura Rd, Bannerghatta Rd, OMR, Hennur, Electronic City).
- **Real-Time Telemetry & Crowding:** Decoupled Socket.IO live GPS collector + independent crowding worker with atomic `live_state.json` IPC and 5-minute Parquet checkpointing.
- **High-Performance Map UI:** Dark-mode Leaflet map with `preferCanvas: True` and **single batched JS marker diffing** (smooth rendering of ~479+ active buses without DOM churn).
- **Namma Metro Integration:**
  - Static network from `Vonter/bmrcl-gtfs` (commit `b5c5a69`, ODbL-1.0): 4 lines (`PURPLE`, `GREEN`, `YELLOW`, `PINK`), 88 stations, 3 interchanges, 4,641 shape points.
  - **252 visually verified official BMRCL timetable records** (`PURPLE`, `GREEN`, `YELLOW`; `PINK` explicitly unavailable).
  - IST schedule engine (`Asia/Kolkata`) with service-day detection, frequency/peak bands, and short-loop handling.
  - **Schedule-based train simulation** (clearly labelled — not live BMRCL GPS).
- **Geographic Analytics:** Toggleable **Bus Density**, **Crowding Heatmap**, **Route Segments**, and **Hour-of-Day × Route** heatmaps using unique deduplicated vehicles.
- **Multimodal Routing Engine (`src/journey_planner.py`):** In-memory directed graph (`10,537` nodes, `264,703` edges, `1,524` ≤500 m walk transfers) combining all 8,870 static BMTC routes and Namma Metro.

![Crowding Analytics](docs/screenshots/crowding_analytics.jpg)

![Route Analytics](docs/screenshots/route_analytics.jpg)

## Architecture

```text
BMTC Socket.IO ──┐
                 ├──► collect_combined.py ──► live_state.json (atomic IPC)
Crowding API  ───┘         │                       │
                           ▼                       ▼
                    Parquet Checkpoints       FastAPI (src/api.py)
                     (every 5 min)            + Metro Router (src/metro_api.py)
                                                   │
                                                   ▼
                                          NiceGUI + Leaflet Dashboard
                                             (src/dashboard.py)
```

> **Two virtual environments** are used locally because `nicegui==3.6.1` requires `python-socketio>=5`, while BMTC's Socket.IO server requires `python-socketio<5`.

## Key Endpoints

### BMTC Live & Analytics
- `GET /api/health` — Collector heartbeat, data source, active vehicle & route counts
- `GET /api/vehicles` — Latest live vehicle positions with independent GPS & crowding freshness
- `GET /api/vehicles/{vehicle_number}` — Single-vehicle details
- `GET /api/crowding` — Latest crowding observations (status `-1` preserved as `unknown`)
- `GET /api/metrics` — Latest collector run validation metrics

### Namma Metro
- `GET /api/metro/lines`, `/api/metro/lines/{line_id}`, `/api/metro/stations`, `/api/metro/interchanges`, `/api/metro/network`
- `GET /api/metro/timetable`, `/api/metro/timetable/metadata`
- `GET /api/metro/service/current`, `/api/metro/service/{line_id}`, `/api/metro/service/{line_id}/schedule`
- `GET /api/metro/simulated-trains`, `/api/metro/simulated-trains/{train_id}`, `/api/metro/simulation/metadata`

## Quick Start

### 1. Start the live collector (`.venv-collector`)
```bash
.venv-collector/bin/python src/collect_combined.py \
  --routes $(.venv-collector/bin/python -c "import json; print(' '.join(json.load(open('data/config/pilot_300_routes.json'))['routes']))") \
  --duration 0 --poll-interval 60 --min-vehicle-interval 120 --checkpoint-interval 300
```

### 2. Start the API + Dashboard (`.venv`)
```bash
PYTHONPATH=src .venv/bin/uvicorn api:app --host 127.0.0.1 --port 8000
```

Open **http://127.0.0.1:8000** in your browser.

### Docker / Render Deployment
`Dockerfile` and `start.sh` package both venvs, automatically start the 385-route collector alongside `uvicorn`, and expose port `${PORT:-8000}`.

## Data Transparency & Limitations

- **BMTC GPS & Crowding:** Live observations. Missing or `-1` crowding is always preserved as `unknown` (never assumed to be available seats).
- **Namma Metro Trains:** No public live BMRCL train GPS feed exists; moving train markers are **schedule-based simulations** driven by official BMRCL frequency tables.
- **Pink Line:** Network geometry is present; timetable and simulation are explicitly marked unavailable.
- **Active Route Counts:** Showing ~117/385 active routes at off-peak times is expected — many static routes are peak-only, low-frequency, or single-direction entries.

## Project Structure

```text
data/config/        # pilot_40_routes.json, pilot_100_routes.json, pilot_300_routes.json (385 IDs)
data/processed/     # Normalized BMTC, Metro & official timetable Parquet datasets
docs/screenshots/   # Dashboard UI screenshots
reports/            # Audit, validation, and architecture reports
src/
  collect_combined.py       # Decoupled live Socket.IO + crowding collector
  live_state.py             # Atomic live_state.json IPC layer
  api.py                    # FastAPI read-only backend
  geo_analytics.py          # Density, crowding, segment & temporal heatmaps
  metro_api.py              # Static Metro, timetable & service endpoints
  metro_schedule_engine.py  # IST service-day & frequency-band engine
  metro_simulation.py       # Schedule-driven train simulation
  journey_planner.py        # Multimodal BMTC + Metro + Walk routing engine
  dashboard.py              # NiceGUI + Leaflet (Canvas + JS diffing) UI
```

## Roadmap

- **Completed:** Phases 1–4C (BMTC live pipeline, crowding freshness fix, geographic heatmaps, Metro static + official timetables + simulation, 385-route expansion, Canvas + batched JS dashboard optimization).
- **Completed (Engine):** Phase 5 Stage 2 (`src/journey_planner.py`).
- **Next:** Phase 5 Stages 3–5 (time-dependent Metro waiting, A* heuristic, `src/planner_api.py`, Journey Planner dashboard tab, end-to-end tests).

## Attribution & Licence

- BMTC API reference and static transit data foundations credited to [`Vonter/open-bmtc-2.0`](https://github.com/Vonter/open-bmtc-2.0).
- Namma Metro static GTFS data sourced from [`Vonter/bmrcl-gtfs`](https://github.com/Vonter/bmrcl-gtfs) (commit `b5c5a69`), licensed under **ODbL-1.0**.
- Official Metro timetable records extracted from images published by BMRCL (`bmrc.co.in/metro-timings/`).
