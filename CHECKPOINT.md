# Project Checkpoint — Eight-Route BMTC Pilot Validation

**Last updated:** 2026-12-21T23:48 IST  
**Phase:** Backend Data Quality & Validation (Frontend development paused)

---

## 1. Eight-Route Pilot Validation Summary

Cross-checked `routes.parquet`, `stops.parquet`, `route_stops.parquet`, `pilot_8_route_details.parquet`, and all **6** live position Parquet files (`2,186` total rows).

| Route ID | Name (Class) | Endpoints | Stops (Exp / Matched) | Unmatched / Dup Seq / Dup Stop | Contiguous | Polyline (chars) | Route Detail | Live Obs (vNos) | `next_stop_id` / `terminal_stop_id` in Route | Status |
| --- | --- | --- | :---: | :---: | :---: | ---: | :---: | :---: | :---: | --- |
| `WflFF29b` | `KIA-8` (Vayu Vajra) | Electronic City KIA → KIA | 47 / 47 | 0 / 0 / 0 | Yes | 4,774 | `UPDATED` | 261 (8) | 100.0% / 100.0% | Valid |
| `grfO68xv` | `KIA-8` (Vayu Vajra) | KIA → Electronic City KIA | 45 / 45 | 0 / 0 / 0 | Yes | 4,511 | `UPDATED` | 666 (11) | 100.0% / 100.0% | Valid |
| `zgEhXER9` | `KIA-9` (Vayu Vajra) | KBS (Majestic) → KIA | 25 / 25 | 0 / 0 / 0 | Yes | 2,583 | `UPDATED` | 92 (11) | 100.0% / 100.0% | Valid |
| `9LafiQjd` | `KIA-9` (Vayu Vajra) | KIA → KBS (Majestic) | 24 / 24 | 0 / 0 / 0 | Yes | 2,492 | `UPDATED` | 102 (12) | 100.0% / 100.0% | Valid |
| `O8oSF0Jc` | `500-D` (Ordinary) | Hebbala → Central Silk Board | 36 / 36 | 0 / 0 / 0 | Yes | 1,030 | `UPDATED` | 0 (0) | N/A | Valid (no live obs) |
| `5TOdeIPI` | `500-D` (Ordinary) | Central Silk Board → Hebbala | 36 / 36 | 0 / 0 / 0 | Yes | 1,693 | `UPDATED` | 598 (12) | 100.0% / 100.0% | Valid |
| `ksAQXR3Z` | `G-4` (Ordinary) | Bannerughatta NP → Brigade Rd | 36 / 36 | 0 / 0 / 0 | Yes | 882 | `UPDATED` | 209 (4) | 100.0% / 100.0% | Valid |
| `rbNeosYb` | `G-4` (Ordinary) | Brigade Rd → Bannerughatta NP | 37 / 37 | 0 / 0 / 0 | Yes | 765 | `UPDATED` | 258 (6) | 100.0% / 100.0% | Valid |

- **Totals:** `286/286` stops matched `stops.parquet` (`0` unmatched, `0` duplicate sequences, `0` duplicate stop IDs, all `0..N-1` contiguous).
- **Route association evidence:** Across all 7 active routes, **100.0%** of `next_stop_id` and `terminal_stop_id` values appear in the corresponding subscribed route's stop sequence.

---

## 2. Live Pipeline & Collector Verification

| Run | Duration | Messages (Snap / Inc / Inv) | Parsed Obs | Duplicates Removed | Unique Buses | Invalid Coords | Missing TS |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| `socket_capture_20261221T162640Z.json` | 15s | 44 (8 / 36 / 0) | 73 | 0 | 38 | 0 | 0 |
| `live_raw_20261221T164414Z.jsonl` | 10m | 1,225 (8 / 1,217 / 0) | 1,245 | 0 | 37 | 0 | 0 |
| `live_raw_20261221T165903Z.jsonl` (reconnect) | 35s | 78 (16 / 62 / 0) | 125 | 30 | 33 | 0 | 0 |
| `20261221T172421Z` (combined + reconnect) | 2m | 197 (16 / 181 / 0) | 238 | 26 | 29 | 0 | 0 |
| `20261221T174016Z` (checkpointing test) | 25s | 37 (8 / 29 / 0) | 53 | 0 | 24 | 0 | 0 |

- **Atomic checkpointing:** Writes `*.parquet.tmp` and `*.json.tmp` in the same directory and uses `os.replace()`. Zero stray `.tmp` files.
- **Cross-process live state (`src/live_state.py`):** Atomically writes `data/processed/live_state.json` every 2s, rejects out-of-order telemetry (`out_of_order_rejected`), and keeps GPS and crowding freshness independent.
- **Crowding status `-1`:** Verified in raw JSONL as HTTP 200 with `{"number": "<vNo>", "status": -1}` and no extra fields. Retained as `unknown`.

---

## 3. Known Anomalies & Unresolved Issues

1. **Direction labels & missing reverse links:** All 8 pilot routes report `direction="UP"` and `reverse_route_id=""` despite forming 4 opposite-direction pairs.
2. **Timetable data absent/incomplete:** All 8 pilot routes report `tt_type=0`, `tt_status=0`, `tt_sid=0` — no scheduled departure times captured yet.
3. **Zero live telemetry on `O8oSF0Jc` (`500-D`, Hebbala → Central Silk Board):** Empty snapshots across all 6 captures; needs daytime check to rule out late-night wind-down vs inactive upstream route ID.
4. **Dependency split:** `nicegui==3.6.1` requires `python-socketio>=5` (Engine.IO 4), while BMTC's live Socket.IO feed requires `python-socketio<5` (Engine.IO 3). Separate venvs are used (`.venv` for API/dashboard, `.venv-collector` for live collector).
5. **Undocumented crowding status pairs:** Upstream meaning of `0/3`, `1/4`, `2/5` remains unverified beyond low/medium/high.

---

## 4. Next Milestones

1. Investigate timetable availability across the 8 pilot routes and `O8oSF0Jc` during daytime hours.
2. Add reverse-route pairing from swapped terminal stops.
3. Expand timetable sync beyond the 50-route smoke test (`src/extract_timetables.py --limit 0`).
4. Resume frontend/UI polish after backend data model is finalized.

