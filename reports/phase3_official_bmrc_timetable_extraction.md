# Phase 3 Report — Official BMRCL Timetable Extraction

**Date:** 2026-12-22 IST  
**Source:** User-supplied official BMRCL timetable images (`https://www.bmrc.co.in/metro-timings/`)  
**Status:** **EXTRACTED & VISUALLY VERIFIED** (`219` records across `8` images; `YELLOW MONDAY` and `PINK` not supplied)

---

## 1. Outputs Created
- **Archived raw images (`data/raw/metro/bmrc_official_timetables/`):** all `8` original images preserved unmodified.
- **Structured datasets (`data/processed/metro/official_timetable/`):**
  - `metro_timetable.parquet` (`219` rows)
  - `metro_timetable.csv` (`219` rows)
  - `metro_timetable_metadata.json`

---

## 2. Extracted Counts

| Line | Records | Service Days Covered |
| --- | ---: | --- |
| **`PURPLE` (L1)** | **91** | Monday, Tue–Fri, Saturday, Sunday (incl. 30 morning/evening short-loop departures) |
| **`GREEN` (L2)** | **71** | Monday, Tue–Fri, Saturday, Sunday |
| **`YELLOW`** | **57** | Tue–Fri (`130+01` trips), Saturday (`97+01`), Sunday (`88.5+02`) |
| **Total** | **219** | `183` frequency bands · `30` short-loop departures · `6` peak frequency bands |

---

## 3. Notable Source Details & Caveats
- Original time/frequency strings preserved verbatim (e.g., `Avg of 3.3 mins`, `Avg 12 mins`, `12.5 mins`, `5.5 mins`).
- **Missing from supplied images:** `YELLOW MONDAY` and `PINK` (all days).
- Notice minor typos present in official BMRCL images themselves (e.g., `20;57` on Green Saturday → transcribed as `20:57`, `Kemepegowda`, `Totall Round trips`).
- Existing `Vonter/bmrcl-gtfs` datasets, `src/api.py`, `src/dashboard.py`, and BMTC collectors were **not modified**.
