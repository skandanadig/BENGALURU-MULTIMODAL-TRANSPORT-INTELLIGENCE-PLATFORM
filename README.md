# Bengaluru Multimodal Transport Intelligence Platform

Data engineering pipeline for collecting, structuring, and validating public transport data for Bengaluru (currently **BMTC** via the unofficial Namma BMTC 2.0 / Chalo API specification in `Pasted text(3).txt`).

Long-term vision: combine BMTC buses, Namma Metro, and potentially Namma Yatri into a multimodal journey planner and crowding intelligence platform.

---

## Current Status

**Phase:** Data Engineering & Collection (BMTC)

| Component | Status | Notes |
| --- | --- | --- |
| Public HTTP API probe | ✅ Done | All 5 prioritized endpoints returned HTTP 200 (no auth) |
| Dataset 1: Route master | ✅ Done | `routes.parquet` (8,870 rows, 25 cols) |
| Dataset 1b: Route-stop sequence | ✅ Done | `route_stops.parquet` (272,040 rows, 6 cols; 99.94% `stop_id` match) |
| Dataset 2: Stop master | ✅ Done | `stops.parquet` (10,449 rows, 13 cols) |
| Dataset 3: Timetable sync | 🟡 Partial | Smoke-tested 50 / 8,870 routes (`route_details_sync.parquet`) |
| Dataset 4: Live bus tracking (Socket.IO) | ✅ End-to-End Verified | 10-min live capture (1,225 msgs, 1,245 obs, 37 buses) + controlled reconnect/resubscription test passed (8/8 routes resubscribed, 30 overlap dups cleanly deduplicated). |
| Dataset 5: Crowd-density observations | 🟡 Partial | Smoke-tested 5 sample buses via `POST /seat/availability` |

---

## Project Structure

```text
bmtc_crowding/
├── README.md
├── Pasted text(3).txt                      # Namma BMTC 2.0 OpenAPI 3.1.0 spec
├── src/
│   ├── config.py                           # Shared endpoints, headers, paths
│   ├── probe_apis.py                       # HTTP 200 connectivity probe
│   ├── extract_stops.py                    # Dataset 2 extractor
│   ├── extract_routes.py                   # Dataset 1 & route-stop extractor
│   ├── extract_timetables.py               # Dataset 3 bulk versioned sync
│   ├── collect_crowding.py                 # Dataset 5 crowding collector
│   ├── collect_live_socket.py              # Dataset 4 Socket.IO streamer (raw JSONL + Parquet)
│   └── parse_live_telemetry.py             # Double-encoded JSON parser, normalizer & validator
└── data/
    ├── raw/
    │   ├── routes_raw.json                 # ~130.2 MB full route directory cache
    │   ├── stops_raw.json                  # ~3.8 MB full stop catalogue cache
    │   ├── socket_capture_20261221T162640Z.json  # 15s live test capture (44 events)
    │   └── live_raw_20261221T164414Z.jsonl       # 10-min live raw capture (1,225 events)
    └── processed/
        ├── routes.parquet                  # 8,870 rows
        ├── route_stops.parquet             # 272,040 rows
        ├── stops.parquet                   # 10,449 rows
        ├── route_details_sync.parquet      # 50 rows (smoke test)
        ├── crowding_observations.parquet   # 5 rows (smoke test)
        ├── live_positions_validation_20261221T162640Z.json
        └── live_positions/
            └── date=2026-12-21/
                ├── live_positions_20261221T162640Z.parquet  # 73 normalized obs (15s)
                └── live_positions_20261221T164414Z.parquet  # 1,245 normalized obs (10m)
```

---

## Verified Endpoints

All returned **HTTP 200** without authentication:

1. `GET /scheduler_v4/v4/bengaluru/routes/id?mode=bus` (~130 MB)
2. `GET /scheduler_v4/v4/bengaluru/stops/id?mode=bus` (~3.8 MB)
3. `POST /scheduler_v4/v5/bengaluru/routedetails`
4. `GET /configuration/crts/live/v2/cities/bengaluru` → `https://crtslb.chalo.com/products/live/partitions/0`
5. `POST /seat/availability` (requires header `mode: "2"`)

### Socket.IO Live Feed Findings (Verified)

- **Protocol:** Engine.IO 3 — requires `"python-socketio[client]<5"` (installed: `python-socketio==4.6.1`, `python-engineio==3.14.2`, `websocket-client==1.9.0`).
- **Double-encoded JSON:**
  - Outer `message` event payload is a JSON string: `{"ref": "routes:<route_id>", "res": ..., "requestId": "..."}`.
  - Snapshot events have `res` as a dict mapping an opaque stream key → **another JSON string** of vehicle telemetry.
  - Incremental updates carry vehicle fields directly inside `res`.
- **Verified live telemetry fields:**
  - `vNo` (vehicle registration number)
  - `_latitude`, `_longitude` (GPS coordinates)
  - `bearing` (heading in degrees)
  - `eta` (seconds to next stop)
  - `_isHalted` (boolean)
  - `tS` (source timestamp, epoch ms)
  - `sId` (next stop ID), `psId` (previous stop ID), `psTime` (previous stop timestamp, epoch ms), `lSId` (last stop ID)
  - `opId` (operator ID, e.g. `5814`), `hVNo` (boolean flag on incremental updates)

### Crowding Status Mapping (`/seat/availability`)

| Code | Mapped Level |
| --- | --- |
| `0`, `3` | `low` (seats available) |
| `1`, `4` | `medium` (standing space only) |
| `2`, `5` | `high` (overcrowded / no seats) |
| other / `-1` | `unknown` |

---

## How to Run

Using the project virtual environment (`.venv`):

```bash
# Probe public HTTP endpoints
.venv/bin/python src/probe_apis.py

# Extract static stop & route masters (routes reuses cached raw JSON)
.venv/bin/python src/extract_stops.py
.venv/bin/python src/extract_routes.py

# Sync route metadata / timetables (smoke test of 50 routes; use --limit 0 for all)
.venv/bin/python src/extract_timetables.py --limit 50 --batch-size 25 --delay 0.3

# Query crowding status for specific buses
.venv/bin/python src/collect_crowding.py --vehicles KA51AJ8574 KA57F6200

# Stream live Socket.IO route updates (saves raw JSONL + partitioned Parquet)
.venv/bin/python src/collect_live_socket.py --routes WflFF29b --duration 30

# Parse & validate an existing raw capture (JSON or JSONL)
.venv/bin/python src/parse_live_telemetry.py --input data/raw/socket_capture_20261221T162640Z.json --save
```

---

## Data Quality Notes

- **Service classes** (`routes.parquet`): `Ordinary` (8,525), `Vajra` (151), `Ordinary Express` (91), `Vayu Vajra` (67), `Express Vistara` (15), `Vajra Vistara` (15), empty (6).
- **Directions** (`routes.parquet`): `UP` (8,867), `DOWN` (3) — most BMTC direction entries are labeled `UP`.
- **Referential integrity:** `99.94%` of `route_stops.stop_id` values match `stops.stop_id`.

---

## Progress Log

- **2026-12-21** — Scaffolded project (`src/`, `data/raw/`, `data/processed/`), probed all 5 public HTTP endpoints (all HTTP 200).
- **2026-12-21** — Extracted full BMTC stop master (10,449 rows) and route master (8,870 rows, 272,040 route-stop rows) to Parquet.
- **2026-12-21** — Smoke-tested timetable sync (50 routes) and crowding API (5 sample buses).
- **2026-12-21** — Built `src/parse_live_telemetry.py` and updated `src/collect_live_socket.py` to preserve unmodified raw JSONL, parse both snapshot and incremental double-encoded messages, deduplicate, validate, and save date-partitioned Parquet (`data/processed/live_positions/date=YYYY-MM-DD/`). Tested against the saved 44-message capture: **8 snapshots, 36 incremental, 0 invalid, 73 observations, 38 unique vehicles, 0 invalid coordinates, 0 missing timestamps, 0 duplicates**.

- **2026-12-21** — Completed 10-minute end-to-end live capture via `src/collect_live_socket.py` across 8 routes: **1,225 messages (8 snapshots, 1,217 incremental, 0 invalid), 1,245 normalized observations, 37 unique vehicles, 0 duplicates, 0 invalid coordinates, 0 missing timestamps**. Median receive latency was `12.3s` (min `0.4s`); one stale snapshot vehicle record (`2026-11-03`) confirmed the importance of preserving `telemetry_timestamp` separately from `received_at`.

- **2026-12-21** — Ran controlled disconnect/reconnect test (`--duration 35 --test-drop-after 10`) on `src/collect_live_socket.py`: `connections=2`, `reconnects=1`, `disconnects=1`, **8/8 routes resubscribed** (`0` failures), `messages_before_drop=28`, `messages_after_reconnect=50`, `16` snapshots (8 initial + 8 post-reconnect), `62` incremental, `125` parsed obs (`30` overlap duplicates cleanly deduplicated → `95` kept), `33` unique vehicles, `0` invalid coordinates, `0` missing timestamps.

### Implemented vs Verified Against Real Streaming Data
- **Verified against real streaming data:** Socket.IO Engine.IO 3 connection, 8-route subscription, append-only raw JSONL writing (`live_raw_20261221T164414Z.jsonl`, 484 KB), online parsing of both snapshot and incremental formats, deduplication, validation, clean exit, date-partitioned Parquet export, **and automatic reconnect + 8/8 route resubscription on forced WebSocket drop** (`live_raw_20261221T165903Z.jsonl`).

---

## Next Steps

1. Update `src/collect_live_socket.py` to parse both double-encoded snapshots and incremental updates, handle reconnects cleanly, and persist structured Parquet/JSONL output.
2. Build a continuous collector pairing live `vNo` values from Socket.IO with periodic `POST /seat/availability` polling.
3. Run full timetable synchronization across all 8,870 routes (`--limit 0`).

