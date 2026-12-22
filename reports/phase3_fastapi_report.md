# Phase 3 Stage 1 Report — Namma Metro FastAPI Integration

**Date:** 2026-12-22 IST  
**Status:** **PASSED — All 5 read-only endpoints verified**

---

## 1. Files Changed / Created
- **Created:** `src/metro_api.py` — dedicated FastAPI `APIRouter(prefix="/api/metro")` with lazy in-memory Parquet caching.
- **Modified:** `src/api.py` — mounted `metro_router` cleanly (+10 lines; zero changes to existing BMTC endpoints).

---

## 2. Implemented Endpoints & Test Results

| Endpoint | HTTP | Payload Size | Notes |
| --- | :---: | ---: | --- |
| `GET /api/metro/lines` | **200** | 1,051 B | Returns all 4 lines (`PURPLE`, `GREEN`, `YELLOW`, `PINK`) with colors & provenance |
| `GET /api/metro/stations` | **200** | 13,963 B | Returns all 88 physical stations with `is_interchange` & connected `lines` |
| `GET /api/metro/stations?line_id=PURPLE` | **200** | 5,987 B | Optional line filter verified |
| `GET /api/metro/lines/PURPLE` | **200** | 28,719 B | Direction-specific ordered station sequences + track geometry |
| `GET /api/metro/interchanges` | **200** | 455 B | Returns all 3 physical interchange stations (`KGWA`, `RVR`, `JDHP`) |
| `GET /api/metro/network` | **200** | 35,192 B | Combined lines, stations, interchanges, and 4 canonical shape polylines |
| `GET /api/metro/lines/NONEXISTENT` | **404** | — | Graceful 404 handling verified |

### BMTC Regression Check
- `GET /api/health` → **HTTP 200** (`566 B`)
- `GET /api/vehicles` → **HTTP 200** (`121,499 B`)

---

## 3. Defect Found & Fixed During Testing
- Direct internal call `list_metro_stations()` inside `get_metro_network()` passed FastAPI's `Query(default=None)` object; fixed by calling `list_metro_stations(line_id=None)`.

---

## 4. Limitations
- Unofficial community GTFS (`Vonter/bmrcl-gtfs`, commit `b5c5a69`, `ODbL-1.0`).
- Static data only: no live train tracking, arrivals, occupancy, or BMTC↔Metro transfers.

