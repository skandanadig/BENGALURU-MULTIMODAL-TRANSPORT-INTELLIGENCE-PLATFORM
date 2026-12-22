# Phase 4B Report — Schedule-Driven Namma Metro Train Simulation

**Date:** 2026-12-22 IST  
**Status:** **PASSED — Deterministic simulation + API + dashboard toggle verified**  
**Git:** Not committed or pushed (awaiting explicit approval).

---

## 1. Files Created / Modified
- **Created:** `src/metro_simulation.py` — deterministic schedule-driven Metro train simulator using `metro_schedule_engine.py`, official frequency bands (`252` records), and GTFS track geometry (`metro_shapes.parquet`).
- **Modified:** `src/metro_api.py` (+38 lines) — added `GET /api/metro/simulated-trains`, `GET /api/metro/simulated-trains/{train_id}`, and `GET /api/metro/simulation/metadata`.
- **Modified:** `src/dashboard.py` (+37 lines) — added **`Trains (Sim)`** toggle switch alongside `Bus` and `Metro` with persistent **`METRO TRAIN POSITIONS — SCHEDULE-BASED SIMULATION`** notice.
- **Created:** `reports/phase4b_metro_train_simulation.md`.

Zero changes made to BMTC collectors, `live_state.json`, BMTC Parquet datasets, or `data/processed/metro/` source datasets.

---

## 2. Configurable Simulation Assumptions (Not Official BMRCL Measurements)
- `AVG_INTERSTATION_RUN_S = 110.0` seconds between consecutive stations
- `STATION_DWELL_S = 25.0` seconds dwell per intermediate stop
- `TERMINAL_TURNAROUND_S = 180.0` seconds

---

## 3. Test Results (All Passed)
- **`09:15 IST` Tuesday:** **`35`** simulated trains across **`['GREEN', 'PURPLE', 'YELLOW']`** (`PINK` excluded).
- **Determinism:** identical timestamp → identical positions.
- **Movement (`+60s`):** **`34/34`** continuing trains moved along track polylines.
- **Outside operating hours (`02:00 IST`):** **`0`** trains.
- **API tests:** `GET /api/metro/simulated-trains?at=...` (`200`), invalid timestamp (`400`), unknown train ID (`404`), `GET /api/metro/simulation/metadata` (`200`).
- **Dashboard:** `GET /` verified after wiring `Trains (Sim)` toggle.

---

## 4. Limitations
- Positions are **schedule-based simulations**, **not** live BMRCL train telemetry.
- `PINK` Line is excluded because no official timetable is available.

