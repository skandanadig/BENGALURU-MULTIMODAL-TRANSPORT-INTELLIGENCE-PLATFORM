# Phase 3.5 Report — Official Namma Metro Timetable API

**Date:** 2026-12-22 IST  
**Status:** **PASSED — All 15/15 API & regression tests passed**

---

## 1. Files Modified / Created
- **Modified:** `src/metro_api.py` (+87 lines; zero changes to `src/api.py`, `src/dashboard.py`, or any BMTC files).
- **Created:** `reports/phase3_5_official_timetable_api_integration.md`.

---

## 2. New Endpoints

| Endpoint | Query Parameters | Notes |
| --- | --- | --- |
| `GET /api/metro/timetable` | `line_id`, `service_day`, `record_type` | Reads `data/processed/metro/official_timetable/metro_timetable.parquet` (`252` records). Explicit **HTTP 404** for `PINK`. **HTTP 400** for invalid filter values. |
| `GET /api/metro/timetable/metadata` | — | Returns provenance, available lines (`GREEN`, `PURPLE`, `YELLOW`), unavailable lines (`PINK`), service-day coverage, and record-type counts. |

---

## 3. Test Results (All Passed)
- Unfiltered `GET /api/metro/timetable` → `252` records
- `line_id`: `PURPLE` (`91`), `GREEN` (`71`), `YELLOW` (`90`)
- `service_day`: `MONDAY` (`104`), `TUESDAY_FRIDAY` (`67`), `SATURDAY` (`49`), `SUNDAY` (`32`)
- `record_type`: `frequency_band` (`216`), `short_loop_departure` (`30`), `peak_frequency_band` (`6`)
- `line_id=PINK` → **HTTP 404** (`"Official timetable for PINK Line is not yet available (deferred; no data invented)."`)
- Invalid filters (`ORANGE`, `FUNDAY`, `magic`) → **HTTP 400**
- Regression: all 8 existing Metro + BMTC endpoints returned **HTTP 200**.

---

## 4. Limitations
- Static scheduled timetables only (no live train tracking or arrivals).
- Pink Line timetable is deferred and explicitly returns HTTP 404.
- Frequency bands are preserved verbatim and never expanded into fabricated departure times.

