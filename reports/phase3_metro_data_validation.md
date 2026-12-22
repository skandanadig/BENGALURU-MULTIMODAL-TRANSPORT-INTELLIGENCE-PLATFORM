# Phase 3 Validation Report — Static Namma Metro Data Layer

**Date:** 2026-12-22 IST  
**Source:** `https://github.com/Vonter/bmrcl-gtfs` (commit `b5c5a69`)  
**Licence:** ODC Open Database License (`ODbL-1.0`) — attribution preserved in `data/raw/metro/LICENSE` and `CITATION.cff`  
**Status:** **PASSED — 0 validation errors**

---

## 1. Imported Files (`data/processed/metro/`)

| File | Rows | Purpose |
| --- | ---: | --- |
| `metro_lines.parquet` | 4 | `PURPLE`, `GREEN`, `YELLOW`, `PINK` with official colors & provenance |
| `metro_stations.parquet` | 88 | Physical parent stations only (`location_type == '1'`), filtered from 505 GTFS stop rows |
| `metro_line_stations.parquet` | 182 | Direction-specific canonical station sequences per `(route_id, direction_id)` |
| `metro_interchanges.parquet` | 3 | Physical stations served by > 1 Metro line (no duplicate station records) |
| `metro_shapes.parquet` | 4,641 | Track geometry across 21 distinct `shape_id`s |
| `metro_transfers_raw.parquet` | 24 | Verbatim GTFS `transfers.txt` |
| `metro_calendar.parquet` | 4 | Verbatim GTFS `calendar.txt` (`20261205`–`20271205`) |
| `metro_metadata.json` | — | Provenance, counts, validation summary, and timetable caveat |

Pinned raw source snapshot stored untouched in `data/raw/metro/`: `bmrcl.zip` (`2.5 MB`), `LICENSE`, `CITATION.cff`.

---

## 2. Interchange Stations Detected

| `station_id` | Station Name | Lines | Line Count |
| --- | --- | --- | ---: |
| `KGWA` | Nadaprabhu Kempegowda Station, Majestic | `GREEN,PURPLE` | 2 |
| `RVR` | Rashtreeya Vidyalaya Road | `GREEN,YELLOW` | 2 |
| `JDHP` | Jayadeva Hospital | `PINK,YELLOW` | 2 |

---

## 3. Validation Results

| Check | Result |
| --- | ---: |
| Missing station coordinates | **0** |
| Duplicate physical `station_id`s | **0** |
| Stations outside Bengaluru bbox (`12.6–13.4 N, 77.2–78.0 E`) | **0** |
| Invalid `station_id` in `metro_line_stations` | **0** |
| Invalid `route_id` in `metro_line_stations` | **0** |
| Non-contiguous station sequences | **0** |
| Invalid shape coordinates | **0** |

---

## 4. Limitations & Provenance Notes
- Unofficial community GTFS (`Vonter/bmrcl-gtfs`, commit `b5c5a69`), **not** an official BMRCL feed.
- Intermediate stop timings in the upstream GTFS (`4,168` trips, `94,510` `stop_times`) are **approximated** from stop spacing, average dwell time, and average speed; they are not imported as confirmed arrival times.
- Short-loop services may be incomplete.
- Existing BMTC datasets, collectors, `api.py`, and `dashboard.py` were not modified.

