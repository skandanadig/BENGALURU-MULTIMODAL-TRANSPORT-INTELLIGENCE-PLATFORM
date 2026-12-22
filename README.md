# Bengaluru Multimodal Transport Intelligence Platform

**Data engineering, live telemetry ingestion, crowding analytics, and planned multimodal journey-planning foundation for Bengaluru public transport.**

This repository currently implements and verifies the **BMTC data engineering and live telemetry ingestion stage**, grounded in the unofficial Namma BMTC 2.0 (Chalo) OpenAPI 3.1.0 specification included in this repository (`Pasted text(3).txt`). It prioritizes reliable raw capture, strict schema normalization, timestamp integrity, and reproducible Parquet storage before introducing downstream databases, APIs, routing engines, or a web frontend.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Project Objectives and Core Use Cases](#2-project-objectives-and-core-use-cases)
3. [Current Project Status](#3-current-project-status)
4. [High-Level System Architecture](#4-high-level-system-architecture)
5. [Detailed Data Ingestion Architecture](#5-detailed-data-ingestion-architecture)
6. [Live Telemetry and Reconnection Architecture](#6-live-telemetry-and-reconnection-architecture)
7. [Proposed Logical Data Model](#7-proposed-logical-data-model)
8. [Planned Multimodal Journey-Planning Architecture](#8-planned-multimodal-journey-planning-architecture)
9. [Technology Stack and Implementation Status](#9-technology-stack-and-implementation-status)
10. [Repository Structure](#10-repository-structure)
11. [Dataset Inventory and Schemas](#11-dataset-inventory-and-schemas)
12. [Setup Instructions](#12-setup-instructions)
13. [Running the Collectors and Parser](#13-running-the-collectors-and-parser)
14. [Data Quality and Reliability](#14-data-quality-and-reliability)
15. [Roadmap and Milestones](#15-roadmap-and-milestones)
16. [Known Limitations](#16-known-limitations)
17. [Responsible API Usage and Disclaimer](#17-responsible-api-usage-and-disclaimer)

---

- **Latest validation reports:**
  - [CHECKPOINT.md](CHECKPOINT.md) — 8-route pilot validation checkpoint
  - [reports/day1_40_route_validation.md](reports/day1_40_route_validation.md) — 40-route morning-peak Stage A/B validation
  - [reports/phase2_geographic_intelligence.md](reports/phase2_geographic_intelligence.md) — heatmaps & temporal analytics validation
  - [reports/phase3_metro_source_audit.md](reports/phase3_metro_source_audit.md) & [reports/phase3_metro_data_validation.md](reports/phase3_metro_data_validation.md) — Namma Metro GTFS audit & validation
  - [reports/phase3_official_bmrc_timetable_extraction.md](reports/phase3_official_bmrc_timetable_extraction.md) & [reports/phase3_5_schedule_intelligence_completion.md](reports/phase3_5_schedule_intelligence_completion.md) — Official BMRCL timetables & IST schedule engine
  - [reports/phase4_live_metro_architecture.md](reports/phase4_live_metro_architecture.md) & [reports/phase4b_metro_train_simulation.md](reports/phase4b_metro_train_simulation.md) — Metro live-feed audit & schedule-driven train simulation
- **Deployment:** Configured via [Dockerfile](Dockerfile) and [start.sh](start.sh) for 24/7 hosting on Render.

## 1. Project Overview

Urban transit analysis requires separating **slowly changing network topology** (routes, stops, sequences, geometries, timetables) from **high-frequency operational observations** (vehicle positions, ETAs, halted state, crowding levels). This project treats BMTC data collection as a data engineering pipeline first:

- Preserve unmodified raw responses (`.json` and append-only `.jsonl`) so downstream parsers can evolve without re-querying upstream APIs.
- Normalize operator payloads into typed, deduplicated, date-partitioned **Parquet** datasets suitable for analytical queries and future ingestion into PostgreSQL/PostGIS.
- Maintain strict separation between source telemetry timestamps (`tS`, `psTime`) and local reception timestamps (`received_at`).

---

## 2. Project Objectives and Core Use Cases

### Current Stage (Data Engineering Foundation)
- Extract and validate the complete BMTC route network, stop catalogue, and ordered route-stop sequences.
- Establish resilient live vehicle telemetry streaming over Socket.IO (Engine.IO 3).
- Synchronize route metadata and timetable flags across the full network.
- Collect historical crowding observations keyed by vehicle registration number and UTC timestamp.

### Long-Term Capabilities (Planned)
- **Multimodal journey planner:** Origin-to-destination routing across BMTC buses, Namma Metro, and walking links, ranked by duration, transfers, ETA, and observed/estimated crowding.
- **Crowding intelligence:** Network-wide historical crowding heatmaps, peak vs off-peak comparisons, and route-segment congestion analytics.

---

## 3. Current Project Status

| Component | Status | Evidence / Notes |
| --- | --- | --- |
| Public HTTP API probing | Tested and verified | All 5 prioritized endpoints returned HTTP 200 without authentication via `src/probe_apis.py` |
| Dataset 1: Route master (`routes.parquet`) | Tested and verified | 8,870 route-direction entries, 25 columns (`routes_raw.json` cached locally at 130.2 MB) |
| Dataset 1b: Route-stop sequence (`route_stops.parquet`) | Tested and verified | 272,040 ordered rows, 6 columns; 99.94% `stop_id` match against `stops.parquet` |
| Dataset 2: Stop master (`stops.parquet`) | Tested and verified | 10,449 stops, 13 columns (`stops_raw.json` 3.78 MB) |
| Dataset 3: Timetable sync (`pilot_8_timetables.parquet`) | Tested and verified | 1,344 entries across 8 pilot routes (`staticData.timeTable`, exact 8/8 match) |
| Dataset 4: Live Socket.IO ingestion (40 routes) | Tested and verified | Morning-peak 15m run: `18,400` msgs, `18,556` obs, `276` unique buses, `33/40` active routes, `99.75%` fresh |
| Dataset 5: Crowding observations (`POST /seat/availability`) | Tested and verified | Morning-peak: `42/42` batches succeeded, `1,750` obs covering `276/276` live buses |
| Cross-process live state (`src/live_state.py`) | Tested and verified | Atomic `live_state.json` IPC every 2s, rejects out-of-order telemetry; fixes stale crowding in API |
| Geographic intelligence (`src/geo_analytics.py`) | Tested and verified | Bus density grid, crowding heatmap, route-segment crowding, cached IST Hour-of-Day × Route heatmap |
| FastAPI backend + NiceGUI dashboard (`src/api.py`, `src/dashboard.py`) | Tested and verified | Dark ops map, 4 tabs, clickable route polylines, ECharts heatmaps, 5 read-only REST endpoints |
| Phase 3: Static Namma Metro layer (`src/extract_metro.py`) | Tested and verified | 4 lines (`PURPLE`, `GREEN`, `YELLOW`, `PINK`), 88 physical stations, 3 interchanges, 4,641 shape points, 0 validation errors |
| Phase 3.5: Official BMRCL timetable & schedule engine (`src/metro_schedule_engine.py`, `src/metro_api.py`) | Tested and verified | 252 verified official records (9 images; `PINK` deferred `404`), IST service-day detection, active/peak/short-loop lookup |
| Phase 4B/4C: Schedule-driven Metro train simulation (`src/metro_simulation.py`) | Tested and verified | Deterministic trains on `PURPLE`/`GREEN`/`YELLOW` along GTFS shapes (`35` at `09:15 IST`, `34/34` move over `+60s`), `Trains (Sim)` toggle |
| 24/7 Docker deployment (`Dockerfile`, `start.sh`) | Ready on Render | Dual-venv container running 40-route collector + FastAPI/NiceGUI on port `8000` |
| Phase 5: Multimodal BMTC + Metro journey planner | Audited & Planned | `762` walk-transfer edges (≤500 m) connect `88/88` Metro stations to BMTC; state-expanded Dijkstra planned |

---

## 4. High-Level System Architecture

```mermaid
flowchart TB
    subgraph EXT["External Data Sources"]
        BMTC_HTTP["BMTC Public HTTP APIs (Implemented)"]
        BMTC_WS["BMTC Socket.IO Feed (Implemented)"]
        BMTC_CROWD["BMTC Seat Availability API (Partial)"]
        METRO["Namma Metro Feeds (Planned)"]
        OSM["OpenStreetMap / Walking Network (Planned)"]
    end

    subgraph ING["Data Ingestion Layer"]
        STATIC_EXT["Static Extractors: routes, stops, timetables (Implemented/Partial)"]
        LIVE_COL["Socket.IO Live Collector (Implemented & Verified)"]
        CROWD_COL["Crowding Poller (Partial)"]
        FUTURE_ING["Metro & OSM Ingestors (Planned)"]
    end

    subgraph RAW["Raw Storage Layer"]
        RAW_JSON["Raw JSON Cache: routes_raw.json, stops_raw.json (Implemented)"]
        RAW_JSONL["Append-Only Raw JSONL: live_raw_*.jsonl (Implemented)"]
    end

    subgraph PROC["Processing & Normalization Layer"]
        PARSER["Telemetry Parser & Validator (Implemented & Verified)"]
        PARQUET["Date-Partitioned & Static Parquet (Implemented & Verified)"]
    end

    subgraph DB["Analytical & Operational Stores (Planned)"]
        PG["PostgreSQL + PostGIS (Planned)"]
        REDIS["Redis Live State Cache (Planned)"]
    end

    subgraph INT["Intelligence & Routing Layer (Planned)"]
        ANALYTICS["Historical Crowding Analytics (Planned)"]
        ROUTER["Multimodal Routing Engine / OTP (Planned)"]
    end

    subgraph APP["Application Layer (Planned)"]
        API["FastAPI Backend (Planned)"]
        UI["React + TypeScript + MapLibre UI (Planned)"]
    end

    BMTC_HTTP --> STATIC_EXT
    BMTC_WS --> LIVE_COL
    BMTC_CROWD --> CROWD_COL
    METRO --> FUTURE_ING
    OSM --> FUTURE_ING

    STATIC_EXT --> RAW_JSON
    LIVE_COL --> RAW_JSONL
    RAW_JSON --> PARQUET
    RAW_JSONL --> PARSER
    PARSER --> PARQUET
    CROWD_COL --> PARQUET
    FUTURE_ING --> PG

    PARQUET --> PG
    LIVE_COL --> REDIS
    PG --> ANALYTICS
    PG --> ROUTER
    REDIS --> API
    ANALYTICS --> API
    ROUTER --> API
    API --> UI

    classDef done fill:#1b4332,stroke:#2d6a4f,color:#ffffff;
    classDef partial fill:#7f4f24,stroke:#b08968,color:#ffffff;
    classDef planned fill:#2b2d42,stroke:#8d99ae,color:#edf2f4;

    class BMTC_HTTP,BMTC_WS,LIVE_COL,RAW_JSON,RAW_JSONL,PARSER,PARQUET done;
    class BMTC_CROWD,STATIC_EXT,CROWD_COL partial;
    class METRO,OSM,FUTURE_ING,PG,REDIS,ANALYTICS,ROUTER,API,UI planned;
```

### Layer Breakdown
- **External Data Sources:** Upstream transit feeds. BMTC HTTP and Socket.IO endpoints are verified; crowding is smoke-tested; Metro and OSM are planned.
- **Data Ingestion Layer:** Pulls bulk static snapshots (`extract_routes.py`, `extract_stops.py`, `extract_timetables.py`) and subscribes to real-time Socket.IO streams (`collect_live_socket.py`). Output is unmodified source payloads.
- **Raw Storage Layer:** Immutable audit trail in `data/raw/` (`routes_raw.json`, `stops_raw.json`, `live_raw_*.jsonl`). Prevents data loss if a parser bug is discovered later.
- **Processing & Normalization Layer:** `parse_live_telemetry.py` and the static extractors convert nested JSON into flat, typed Parquet tables with explicit UTC timestamps and validation checks.
- **Analytical & Operational Stores (Planned):** PostgreSQL/PostGIS for geospatial joins (e.g., matching buses to route segments and transfer points) and Redis for low-latency live vehicle state.
- **Intelligence & Routing Layer (Planned):** Historical crowding aggregation and multimodal path generation.
- **Application Layer (Planned):** FastAPI REST/WebSocket API serving a React/TypeScript frontend with MapLibre map rendering.

---

## 5. Detailed Data Ingestion Architecture

```mermaid
flowchart LR
    subgraph STATIC["Static Network Pipeline (Implemented / Partial)"]
        S1["BMTC Static APIs: routes/id, stops/id, routedetails"]
        S2["Raw JSON Cache: routes_raw.json, stops_raw.json"]
        S3["Validation & Normalization"]
        S4["Static Parquet: routes, route_stops, stops, route_details_sync"]
        S1 --> S2 --> S3 --> S4
    end

    subgraph LIVE["Live Telemetry Pipeline (Implemented & Verified)"]
        L1["Socket.IO Stream: routes:route_id"]
        L2["Append-Only Raw JSONL"]
        L3["Double-Encoded JSON Parsing: Snapshots + Incremental"]
        L4["Schema Normalization"]
        L5["Deduplication: vNo + tS + subscribed_route_id"]
        L6["GPS & Timestamp Validation"]
        L7["Date-Partitioned Parquet: date=YYYY-MM-DD"]
        L1 --> L2 --> L3 --> L4 --> L5 --> L6 --> L7
    end

    subgraph CROWD["Crowding Pipeline (Planned Integration)"]
        C1["Live Vehicle Numbers (vNo)"]
        C2["POST /seat/availability"]
        C3["Timestamped Crowding Observations"]
        C4["Historical Crowding Parquet"]
        C1 --> C2 --> C3 --> C4
    end

    subgraph FUTURE["Future Downstream Storage (Planned)"]
        PG["PostgreSQL + PostGIS"]
        RD["Redis"]
    end

    L7 -.-> C1
    S4 -.-> PG
    L7 -.-> PG
    C4 -.-> PG
    L1 -.-> RD

    classDef done fill:#1b4332,stroke:#2d6a4f,color:#ffffff;
    classDef planned fill:#2b2d42,stroke:#8d99ae,color:#edf2f4;

    class S1,S2,S3,S4,L1,L2,L3,L4,L5,L6,L7 done;
    class C1,C2,C3,C4,PG,RD planned;
```

### Pipeline Mechanics
- **Raw vs Processed Data:** Raw JSON/JSONL files preserve original payloads verbatim (never overwritten). Processed Parquet files are columnar, compressed, strongly typed, and safe to rebuild from raw captures at any time.
- **Timestamp Integrity:** Every live observation stores both `telemetry_timestamp` (from source `tS` in epoch ms, converted to UTC ISO-8601) and `received_at` (local UTC reception time). This prevents stale cached vehicles from masquerading as fresh updates.
- **Deduplication:** Duplicate records across overlapping snapshots (such as after a reconnect) are removed using `(vehicle_number, telemetry_timestamp_ms, subscribed_route_id)`, keeping the first occurrence deterministically.
- **Historical Partitioning:** Live Parquet output is partitioned by UTC reception date (`data/processed/live_positions/date=YYYY-MM-DD/live_positions_<run_tag>.parquet`) to support incremental archival and bounded scans.

---

## 6. Live Telemetry and Reconnection Architecture

```mermaid
sequenceDiagram
    participant C as Collector (collect_live_socket.py)
    participant CFG as Configuration API
    participant SIO as Socket.IO Server (Engine.IO 3)
    participant J as Raw JSONL Writer
    participant P as Telemetry Parser
    participant PQ as Parquet Writer

    C->>CFG: GET /configuration/crts/live/v2/cities/bengaluru
    CFG-->>C: baseUrl + path (/products/live/partitions/0)

    C->>SIO: Connect (WebSocket)
    SIO-->>C: connect (initial sid)
    C->>SIO: Emit subscribe for 8 routes
    SIO-->>C: 8 Snapshot messages (requestId set)
    SIO-->>C: Incremental messages (requestId null)

    C->>J: Append unmodified raw messages (live_raw_*.jsonl)

    Note over C,SIO: Controlled drop triggered at t=10s
    SIO--xC: disconnect (connection_lost)
    C->>SIO: Automatic reconnect (reconnection=True)
    SIO-->>C: connect (new sid, reconnect_count=1)
    C->>SIO: Resubscribe to all 8 routes (8/8 OK)
    SIO-->>C: 8 Fresh snapshots + resumed incremental stream
    C->>J: Continue appending raw messages

    C->>P: Parse & normalize all session events
    P->>P: Unpack double-encoded JSON + deduplicate overlaps
    P->>PQ: Write date-partitioned Parquet

    Note over C,PQ: Verified metrics: 78 msgs, 16 snapshots, 62 incremental, 125 obs, 30 overlap dups removed -> 95 kept, 33 vehicles, 0 invalid coords/ts
```

### Reconnection Behaviour (Verified)
- `python-socketio==4.6.1` (`reconnection=True, reconnection_attempts=5, reconnection_delay=2`) re-establishes the transport and re-invokes `connect()`.
- Each new connection receives a new `sid`, so resubscribing inside `connect()` does not create duplicate server-side subscriptions or multiple active sockets.
- Overlapping snapshot records emitted after resubscription are deduplicated downstream by `parse_live_telemetry.py`.
- Structured `EVENT=...` log lines record `connect_established`, `connection_lost`, `reconnect_success`, `subscribe_ok` / `subscribe_fail` per route, and `lifecycle_summary`.

---

## 7. Proposed Logical Data Model

> **Note:** This is the **proposed logical data model** for the full platform. Only the flat BMTC Parquet datasets listed in [Section 11](#11-dataset-inventory-and-schemas) exist today. Database tables have not been created yet.

```mermaid
erDiagram
    OPERATORS ||--o{ ROUTES : operates
    OPERATORS ||--o{ VEHICLES : owns
    OPERATORS ||--o{ STOPS : defines
    OPERATORS ||--o{ METRO_ROUTES : operates
    OPERATORS ||--o{ STATIONS : defines

    ROUTES ||--o{ ROUTE_STOPS : contains
    STOPS ||--o{ ROUTE_STOPS : appears_in
    ROUTES ||--o| ROUTE_DETAILS : syncs
    ROUTES ||--o{ TIMETABLES : schedules
    SERVICE_CALENDARS ||--o{ TIMETABLES : governs

    VEHICLES ||--o{ VEHICLE_POSITIONS : emits
    VEHICLES ||--o{ CROWDING_OBSERVATIONS : reports
    ROUTES ||--o{ VEHICLE_POSITIONS : subscribed_as

    OPERATORS {
        string operator_id PK
        string name
        string mode
    }
    ROUTES {
        string route_id PK
        string operator_id FK
        string route_name
        string direction
        string service_class
        int total_distance_m
        string polyline
    }
    STOPS {
        string stop_id PK
        string operator_id FK
        string short_id
        string stop_name
        float stop_lat
        float stop_lon
    }
    ROUTE_STOPS {
        string route_id FK
        string stop_id FK
        int stop_sequence
    }
    ROUTE_DETAILS {
        string route_id PK
        int version
        int global_version
        string status
        bool has_timetable_data
    }
    TIMETABLES {
        string timetable_id PK
        string route_id FK
        string calendar_id FK
        string departure_time
        string trip_type
    }
    SERVICE_CALENDARS {
        string calendar_id PK
        string day_type
        string valid_from
        string valid_to
    }
    VEHICLES {
        string vehicle_pk PK
        string operator_id FK
        string registration_number
    }
    VEHICLE_POSITIONS {
        string position_id PK
        string vehicle_pk FK
        string subscribed_route_id FK
        string next_stop_id
        string previous_stop_id
        float latitude
        float longitude
        float bearing
        int eta_seconds
        bool is_halted
        timestamp telemetry_timestamp
        timestamp received_at
    }
    CROWDING_OBSERVATIONS {
        string observation_id PK
        string vehicle_pk FK
        int status_code
        string crowding_level
        timestamp observed_at
    }
    METRO_ROUTES {
        string metro_route_id PK
        string operator_id FK
        string line_name
    }
    STATIONS {
        string station_id PK
        string operator_id FK
        string station_name
        float lat
        float lon
    }
```

### Modeling Principles
- Original operator identifiers (`route_id`, `stop_id`, `opId`) are preserved verbatim.
- `VEHICLES` uses a surrogate `vehicle_pk` scoped with `operator_id` rather than assuming registration numbers are globally unique across operators or time.
- `subscribed_route_id` in `VEHICLE_POSITIONS` records the Socket.IO subscription reference (`routes:<route_id>`), not an unverified claim of the vehicle's actual route assignment.

---

## 8. Planned Multimodal Journey-Planning Architecture

> **Status:** Planned architecture — not yet implemented.

```mermaid
flowchart LR
    U["Origin & Destination"] --> GEO["Geocoding Service"]
    GEO --> WALK["Walking Network Lookup (OSM)"]

    subgraph GRAPH["Unified Transit Graph (Planned)"]
        BMTC_G["BMTC Route & Stop Graph"]
        METRO_G["Namma Metro Network"]
        XFER["Transfer-Point Matching"]
        BMTC_G --- XFER --- METRO_G
    end

    WALK --> GRAPH
    GRAPH --> GEN["Candidate Journey Generation"]
    GEN --> ETA["ETA & Live Position Enrichment"]
    ETA --> RANK["Crowding-Aware Ranking"]
    RANK --> RESP["Journey Response to Frontend"]

    classDef planned fill:#2b2d42,stroke:#8d99ae,color:#edf2f4;
    class U,GEO,WALK,BMTC_G,METRO_G,XFER,GEN,ETA,RANK,RESP planned;
```

---

## 9. Technology Stack and Implementation Status

| Layer | Technology | Status |
| --- | --- | --- |
| Runtime | Python 3.9.6 (`.venv`) | Implemented & verified |
| HTTP ingestion | `requests` | Implemented & verified |
| Live streaming | `python-socketio==4.6.1`, `python-engineio==3.14.2`, `websocket-client==1.9.0` (Engine.IO 3) | Implemented & verified |
| Processing & storage | `pandas`, `pyarrow`, Parquet, JSON / JSONL | Implemented & verified |
| Relational / geospatial DB | PostgreSQL + PostGIS | Planned |
| Live state cache | Redis | Planned |
| Multimodal routing | OpenTripPlanner (candidate) | Planned |
| Backend API | FastAPI | Planned |
| Frontend UI & maps | React, TypeScript, MapLibre | Planned |

---

## 10. Repository Structure

```text
bmtc_crowding/
├── .gitignore
├── Pasted text(3).txt                       # Namma BMTC 2.0 OpenAPI 3.1.0 specification
├── README.md
├── data/
│   ├── raw/
│   │   ├── routes_raw.json                  # Cached ~130.2 MB (gitignored)
│   │   ├── stops_raw.json                   # ~3.78 MB
│   │   ├── socket_capture_20261221T162640Z.json   # 15s initial test capture (44 msgs)
│   │   ├── live_raw_20261221T164414Z.jsonl        # 10-min live capture (1,225 msgs)
│   │   └── live_raw_20261221T165903Z.jsonl        # 35s reconnect test capture (78 msgs)
│   └── processed/
│       ├── routes.parquet                   # 8,870 rows, 25 cols
│       ├── route_stops.parquet              # 272,040 rows, 6 cols
│       ├── stops.parquet                    # 10,449 rows, 13 cols
│       ├── route_details_sync.parquet       # 50 rows (smoke test)
│       ├── crowding_observations.parquet    # 5 rows (smoke test)
│       ├── live_positions_validation_20261221T162640Z.json
│       └── live_positions/
│           └── date=2026-12-21/             # Date-partitioned live Parquet files
└── src/
    ├── config.py                            # Shared endpoints, headers, metadata, paths
    ├── probe_apis.py                        # Connectivity probe for public HTTP APIs
    ├── extract_stops.py                     # Dataset 2 extractor
    ├── extract_routes.py                    # Dataset 1 & route-stop sequence extractor
    ├── extract_timetables.py                # Dataset 3 versioned sync (smoke-tested)
    ├── api.py                               # Lightweight localhost FastAPI backend
    ├── dashboard.py                         # NiceGUI dark-themed BMTC Live Monitor (paused)
    ├── live_state.py                        # Atomic cross-process live_state.json store
    ├── collect_crowding.py                  # Dataset 5 crowding collector (retry/backoff + raw JSONL)
    ├── collect_combined.py                  # Decoupled continuous live + crowding collector
    ├── collect_live_socket.py               # Dataset 4 Socket.IO streamer + reconnect logging
    └── parse_live_telemetry.py              # Double-encoded JSON parser, normalizer & validator
```

---

## 11. Dataset Inventory and Schemas

| Dataset | File / Path | Rows | Columns | Notes |
| --- | --- | ---: | ---: | --- |
| Route master | `data/processed/routes.parquet` | 8,870 | 25 | `route_id`, `reverse_route_id`, `route_name`, `direction`, `service_class`, start/end stops, `stop_count`, `total_distance_m`, `polyline`, timetable & flag fields, `extracted_at` |
| Route-stop sequence | `data/processed/route_stops.parquet` | 272,040 | 6 | `route_id`, `stop_sequence`, `stop_id`, `stop_name`, `stop_lat`, `stop_lon` |
| Stop master | `data/processed/stops.parquet` | 10,449 | 13 | `stop_id`, `short_id`, `stop_name`, `stop_name_kn`, `stop_lat`, `stop_lon`, `transport_type`, `station_type`, `city`, `state_code`, `rms_stage_id`, `rms_stop_name`, `extracted_at` |
| Timetable sync | `data/processed/route_details_sync.parquet` | 50 | 13 | Smoke test via `POST /routedetails` (`--limit 0` for full network) |
| Live positions | `data/processed/live_positions/date=YYYY-MM-DD/` | 1,413 total across 3 runs | 19 | `vehicle_number`, `latitude`, `longitude`, `bearing`, `eta_seconds`, `is_halted`, `telemetry_timestamp`, `next_stop_id`, `previous_stop_id`, `previous_stop_timestamp`, `terminal_stop_id`, `operator_id`, `subscribed_route_id`, `received_at`, `message_type`, `stream_key`, `telemetry_timestamp_ms`, `previous_stop_timestamp_ms`, `raw_hvno` |
| Crowding observations | `data/processed/crowding_observations.parquet` | 5 | 4 | Smoke test: `vehicle_number`, `status_code`, `crowding_level`, `observed_at` |

### Crowding Status Code Mapping (`POST /seat/availability`)

| Code | Mapped Level |
| --- | --- |
| `0`, `3` | `low` (seats available) |
| `1`, `4` | `medium` (standing space only) |
| `2`, `5` | `high` (overcrowded / no seats) |
| `-1` / other | `unknown` |

---

## 12. Setup Instructions

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install requests pandas pyarrow tqdm python-dotenv "python-socketio[client]<5"
```

> Engine.IO 3 requires `python-socketio[client]<5` (which installs `python-engineio<4`). Newer `python-socketio>=5` versions use Engine.IO 4 and will not connect to the BMTC Socket.IO endpoint.

---

## 13. Running the Collectors and Parser

```bash
# 1. Verify connectivity to public HTTP endpoints
.venv/bin/python src/probe_apis.py

# 2. Extract static stop and route datasets (routes reuses cached raw JSON)
.venv/bin/python src/extract_stops.py
.venv/bin/python src/extract_routes.py

# 3. Sync route metadata / timetables (use --limit 0 for all 8,870 routes)
.venv/bin/python src/extract_timetables.py --limit 50 --batch-size 25 --delay 0.3

# 4. Stream live Socket.IO telemetry (writes raw JSONL + partitioned Parquet)
.venv/bin/python src/collect_live_socket.py \
  --routes WflFF29b grfO68xv zgEhXER9 9LafiQjd O8oSF0Jc 5TOdeIPI ksAQXR3Z rbNeosYb \
  --duration 600

# 5. Optional: run controlled reconnect test
.venv/bin/python src/collect_live_socket.py --routes WflFF29b grfO68xv --duration 35 --test-drop-after 10

# 6. Re-parse and validate any existing raw capture offline
.venv/bin/python src/parse_live_telemetry.py --input data/raw/socket_capture_20261221T162640Z.json --save

# 7. Query crowding observations for specific vehicle numbers
.venv/bin/python src/collect_crowding.py --vehicles KA51AJ8574 KA57F6200

# 8. Run combined live telemetry + crowding collector with atomic 5-min checkpoints (use --duration 0 for continuous until Ctrl+C)
.venv/bin/python src/collect_combined.py --duration 720 --checkpoint-interval 300 --poll-interval 30 --min-vehicle-interval 60

# 9. Start the localhost FastAPI backend + NiceGUI Live Monitor dashboard (ONE command)
.venv/bin/uvicorn src.api:app --host 127.0.0.1 --port 8000
# Open http://127.0.0.1:8000 in your browser for the dashboard
# Open http://127.0.0.1:8000/api/health for the REST API
```

### FastAPI Endpoints (Localhost Only)

| Endpoint | Description |
| --- | --- |
| `GET /api/health` | Collector status, latest telemetry & crowding timestamps, last checkpoint, active vehicle count, route count, reconnect & failure counts |
| `GET /api/vehicles` | Latest position per vehicle with coordinates, bearing, ETA, `subscribed_route_id`, timestamps, and freshness label (`fresh`/`delayed`/`stale`) |
| `GET /api/crowding` | Latest crowding observation per vehicle with raw status code, mapped status, and request/response timestamps |
| `GET /api/vehicles/{vehicle_number}` | Combined latest position + crowding details for one vehicle (`404` if not found) |
| `GET /api/metrics` | Latest validation report metrics, Socket.IO lifecycle stats, and crowding status distribution |

---

## 14. Data Quality and Reliability

### Verified Live Capture Metrics

| Run | Duration | Messages (Snap / Inc / Inv) | Parsed Obs | Duplicates Removed | Unique Buses | Invalid Coords | Missing TS |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Initial capture (`socket_capture_20261221T162640Z.json`) | 15s | 44 (8 / 36 / 0) | 73 | 0 | 38 | 0 | 0 |
| End-to-end live (`live_raw_20261221T164414Z.jsonl`) | 10m | 1,225 (8 / 1,217 / 0) | 1,245 | 0 | 37 | 0 | 0 |
| Controlled reconnect (`live_raw_20261221T165903Z.jsonl`) | 35s | 78 (16 / 62 / 0) | 125 | 30 | 33 | 0 | 0 |
| Combined live + crowding (`20261221T172421Z`) | 2m | 197 (16 / 181 / 0) | 238 | 26 | 29 | 0 | 0 |

In the 2-minute combined run (`validation_report_20261221T172421Z.json`):
- **Live freshness:** `207` fresh (0–60s), `2` delayed (60–300s), `3` stale (>300s).
- **Crowding:** `2` batches sent, `0` failed, `58` observations covering all `29/29` live vehicles (`30` `seats_available`, `4` `standing_only`, `24` `unknown`).
- **Reconnect:** `1` controlled drop, `1` reconnect, `8/8` routes resubscribed, `70` msgs before drop, `127` msgs after reconnect.

### Additional Quality Findings
- **Referential integrity:** `99.94%` of `route_stops.stop_id` values exist in `stops.parquet`.
- **Service classes (`routes.parquet`):** `Ordinary` (8,525), `Vajra` (151), `Ordinary Express` (91), `Vayu Vajra` (67), `Express Vistara` (15), `Vajra Vistara` (15), empty (6).
- **Directions (`routes.parquet`):** `UP` (8,867), `DOWN` (3) — most BMTC route entries carry `direction=UP`.
- **Latency (`received_at - telemetry_timestamp` on 10m run):** min `0.4s`, median `12.3s`, max `4,142,411.6s` (one stale cached record from `2026-11-03` present in the initial snapshot).

---

## 15. Roadmap and Milestones

1. **Completed:** BMTC API verification, static route/stop extraction, 40-route morning-peak live + crowding validation (`276` buses, `18,556` obs, `42/42` crowding batches), atomic `live_state.json` IPC.
2. **Completed:** NiceGUI + Leaflet dark operations dashboard, crowding heatmap, route-segment crowding, and cached IST Hour-of-Day × Route heatmap (`src/geo_analytics.py`).
3. **Completed:** Phase 3 static Namma Metro data layer (`4` lines, `88` stations, `3` interchanges, `4,641` shape points), Phase 3.5 official BMRCL timetables (`252` records) & IST schedule engine, and Phase 4B/4C schedule-driven Metro train simulation (`Trains (Sim)` toggle).
4. **Planned — Phase 5 Multimodal Journey Planner:**
   - **Graph:** `10,449` BMTC stops + `88` Metro stations + **`762`** Haversine ≤ 500 m walk-transfer edges (verified **`88/88`** Metro stations connected to BMTC; `404` edges within 300 m).
   - **Algorithm:** State-expanded Dijkstra (`heapq`, zero new dependencies) with transfer penalties and active-headway wait estimates from `metro_schedule_engine.py` (`PINK` marked unavailable).
   - **API (`src/planner_api.py`):** `GET /api/planner/search?q=<name>` and `GET /api/planner/route?origin=<id>&dest=<id>&mode=all|bus|metro&at=<ISO8601>`.
   - **UI:** Journey Planner tab in `src/dashboard.py` drawing BMTC (cyan), Metro (official line color), and walk transfer (dashed grey) legs on the existing Leaflet map.
   - **Disclosures:** Straight-line walk approximations (not OSM pedestrian paths), speed-based BMTC estimates, and live crowding limited to the 40 monitored routes.

---

## 16. Known Limitations

- **Double-encoded Socket.IO payloads:** Both the outer `message` event and per-vehicle snapshot entries inside `res` arrive as JSON strings.
- **Stale snapshot vehicles:** Initial route snapshots can contain vehicles with old `tS` timestamps; downstream analytics must filter on `telemetry_timestamp` freshness.
- **No electric vs diesel distinction:** As documented in `Pasted text(3).txt`, service class (`spf`) only distinguishes AC/service tiers, not powertrain.
- **Partial crowding coverage:** Some vehicles return status `-1` (`unknown`) from `/seat/availability`; the reason for duplicate code pairs (`0/3`, `1/4`, `2/5`) is unverified.
- **Direction labels:** Almost all BMTC routes report `direction=UP`, so directional pairing should rely on `reverse_route_id` and terminal stops rather than `direction` alone.

---

## 17. Responsible API Usage and Disclaimer

This project uses undocumented, publicly accessible endpoints described in `Pasted text(3).txt` for **research and data engineering purposes only**. It is **not affiliated with, endorsed by, or supported by BMTC or Chalo**.

- Keep request rates modest and cache static responses locally (`routes_raw.json`, `stops_raw.json`).
- Do not hammer `GET /routes/id` (~130 MB) in polling loops.
- Respect upstream service stability and stop collection if endpoints change or restrict access.
