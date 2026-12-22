# Phase 4 Architecture Investigation — Live Namma Metro Train Tracking

**Date:** 2026-12-22 IST  
**Status:** **INVESTIGATION COMPLETE — BLOCKED (No Public Live BMRCL Feed)**  
**Code / Git:** No files modified, nothing committed or pushed.

---

## 1. Existing BMTC Architecture (Directly Reusable)

The BMTC pipeline uses a clean, decoupled pattern that can be mirrored 1-to-1 for Metro once a real feed is available:

```text
Upstream live feed -> Collector (reconnect + raw JSONL) -> Parser (UTC + dedup)
  -> Atomic live_state.json (out-of-order rejection) + 5-min Parquet checkpoints
  -> FastAPI router -> NiceGUI Leaflet markers
```

- Reusable components/patterns: atomic temp-file + `os.replace()` state writes (`src/live_state.py`), out-of-order timestamp rejection, independent freshness classification (`fresh` 0–60s, `delayed` 60–300s, `stale` >300s), periodic Parquet checkpointing, and modular `APIRouter` (`src/metro_api.py`).

---

## 2. Genuine Metro Telemetry Sources Investigated

1. **BMRCL Official / Public APIs:** No public, unauthenticated live train-position (GPS) or GTFS-RT endpoint is exposed.
2. **Namma BMTC 2.0 / Chalo OpenAPI (`Pasted text(3).txt`):** `METRO` appears only for ONDC Metro ticketing/fare operations and static stop-list diagrams — **no** live train position feed.
3. **India Urban Data Exchange (IUDX) / Institutional Partner Feeds:** Live BMRCL feeds are restricted to approved partners / institutional onboarding through BMRCL IT/Operations or IUDX.

---

## 3. Proposed Metro Live Architecture (When Feed Access Exists)

- **Separate modules (do not mix with BMTC):**
  - `src/collect_metro_live.py` → `data/raw/metro/live/metro_live_<run_tag>.jsonl`
  - `src/parse_metro_live.py` → `data/processed/metro/live_positions/date=YYYY-MM-DD/`
  - `data/processed/metro/live_state.json`
  - `GET /api/metro/live/vehicles` & `GET /api/metro/live/health` (in `src/metro_api.py`)
- **Proposed normalized schema:**
  `train_id`, `line_id`, `direction_id`, `latitude`, `longitude`, `current_station_id`, `next_station_id`, `status`, `telemetry_timestamp`, `received_at`, `source`.

---

## 4. Blockers & Recommended Path

- **Hard blocker:** No public real-time BMRCL vehicle-position API is available without partner/IUDX credentials.
- **Per project rules:** We will **not** simulate live train positions or present timetable-interpolated positions as live telemetry.
- **Recommended next milestone:** Build **BMTC ↔ Namma Metro walk-transfer matching & multimodal journey planning** using our validated static BMTC routes/stops (`routes.parquet`, `stops.parquet`), validated Metro network (`metro_stations.parquet`, `metro_lines.parquet`), official BMRCL timetables (`252` records), and live BMTC crowding!

