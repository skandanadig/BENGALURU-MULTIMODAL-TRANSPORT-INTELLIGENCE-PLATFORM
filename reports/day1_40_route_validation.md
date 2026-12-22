# Day 1 Validation Report — 40-Route BMTC Live Pipeline (COMPLETE)

**Date:** 2026-12-22 IST  
**Final Recommendation:** **40 routes APPROVED** — stable during morning peak hours with zero errors, zero reconnects, and 42/42 crowding batch successes.

---

## 1. Executive Summary
- Created and validated `data/config/pilot_40_routes.json` (**40 unique route IDs**, including all 8 original pilot routes).
- **Stage A (20 routes, 5 minutes, 00:05 IST): PASSED** (`20261221T183540Z`).
- **Stage B (40 routes, 15 minutes, 09:04 IST morning peak): PASSED** (`20261222T033418Z`) — **`18,400` messages, `18,556` observations, `276` unique vehicles, `1,750` crowding observations, `0` failures.**

---

## 2. Stage A Results — 20 Routes (5 Minutes, 00:05 IST)
- **Run tag:** `20261221T183540Z` (exit code `0`)
- **Settings:** `--poll-interval 45 --min-vehicle-interval 90 --checkpoint-interval 300`
- **Socket.IO:** `20/20` subscribed, `0` failures, `0` reconnects
- **Live telemetry:** `312` msgs (`20` snapshots, `292` incremental, `0` invalid), `311` obs (`0` duplicates), `20` unique vehicles, `0` invalid coords, `0` missing timestamps
- **Freshness:** `304` fresh, `2` delayed, `5` stale
- **Crowding:** `3/3` batches succeeded, `60` obs (`31` `seats_available`, `8` `standing_only`, `21` `unknown`)

---

## 3. Stage B Results — 40 Routes (15 Minutes, 09:04 IST Morning Peak)
- **Run tag:** `20261222T033418Z` (exit code `0`, `15m2s`)
- **Settings:** `--poll-interval 60 --min-vehicle-interval 120 --checkpoint-interval 300`
- **Socket.IO:** `40/40` subscribed, `0` failures, `0` reconnects, `3` atomic checkpoints written
- **Live telemetry:** `18,400` msgs (`40` snapshots, `18,360` incremental, `0` invalid), **`18,556` obs (`0` duplicates, `0` invalid coords, `0` missing timestamps)**
- **Freshness:** **`18,510` fresh (99.75%)**, `35` delayed, `11` stale, `0` future skew
- **Unique vehicles:** **`276`**
- **Routes with live observations:** **`33/40`**
- **Routes with 0 observations (empty feed, no subscription failure):** `7` (`EQVFgkMV`, `ZRMgEnqN`, `89e9CGG1`, `ZRsvy24W`, `HGNi47G6`, `rTQmlyVm`, `ElkgsJrb`)
- **Crowding (`POST /seat/availability`):** **`42/42` batches succeeded**, `0` failed, `0` retries, `0` missing vehicles, **`1,750` observations** covering **`276/276` live vehicles**
  - `seats_available`: **`940`** (`53.7%`)
  - `standing_only`: **`401`** (`22.9%`)
  - `overcrowded`: **`124`** (`7.1%`)
  - `unknown` (`-1`): **`285`** (`16.3%`)

---

## 4. Outputs Generated
- `data/raw/live/live_raw_20261222T033418Z.jsonl`
- `data/raw/crowding/crowding_raw_20261222T033418Z.jsonl`
- `data/processed/live_positions/date=2026-12-22/live_positions_20261222T033418Z.parquet`
- `data/processed/crowding_observations/date=2026-12-22/crowding_observations_20261222T033418Z.parquet`
- `data/processed/validation_report_20261222T033418Z.json`

---

## 5. Recommendation
**Proceed to Day 2 on all 40 routes.** The pipeline handled morning-peak traffic (`~20 msgs/sec`, `276` concurrent buses, `42` crowding batches) with zero failures and `99.75%` fresh telemetry.
