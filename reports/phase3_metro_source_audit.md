# Phase 3 Source Audit — Namma Metro (`Vonter/bmrcl-gtfs`)

**Audit Date:** 2026-12-22 IST  
**Mode:** Strictly read-only (no project code modified, no dependencies installed, no commits)  
**Repository:** `https://github.com/Vonter/bmrcl-gtfs` (unofficial community dataset — **not** an official BMRCL feed)  
**Audited Commit:** `b5c5a69` (`Add elevated section of Pink Line and update Yellow Line timetable`)  
**Licence:** **ODC Open Database License (ODbL)** — requires attribution to BMRCL/OpenStreetMap/Vonter and share-alike for adapted databases.

---

## 1. Repository & Archive Summary

Two GTFS archives are provided under `gtfs/`:
- `gtfs/bmrcl.zip` (`2,619,067` bytes) — expanded timetable GTFS (**22 `.txt` files**)
- `gtfs/bmrcl-frequencies.zip` (`2,170,365` bytes) — frequency-based variant

Supporting repo files include `fetch.py` (scrapes official BMRCL timetable images), `schedule/*.json` (transcribed headway bands & turn-back trips), `osm.py` (Overpass API spatial fetch into `geojson/export.geojson`), `parse.py`, `gtfs.py`, `validate.py`, `validation/`, `LICENSE`, and `CITATION.cff`.

---

## 2. `bmrcl.zip` File Inventory, Row Counts & Schemas

| File | Rows | Columns |
| --- | ---: | --- |
| `agency.txt` | 1 | `agency_id`, `agency_name`, `agency_url`, `agency_timezone`, `agency_lang`, `agency_phone`, `agency_fare_url` |
| `areas.txt` | 88 | `area_id`, `area_name` |
| `attributions.txt` | 2 | `attribution_id`, `organization_name`, `is_producer`, `is_operator`, `is_authority`, `attribution_url` |
| `calendar.txt` | 4 | `monday`..`sunday`, `start_date`, `end_date`, `service_id` |
| `calendar_dates.txt` | 50 | `service_id`, `date`, `exception_type` |
| `fare_attributes.txt` | 9 | `fare_id`, `price`, `currency_type`, `payment_method`, `transfers`, `transfer_duration`, `agency_id` |
| `fare_leg_rules.txt` | 45,936 | `leg_group_id`, `network_id`, `from_area_id`, `to_area_id`, `from_timeframe_group_id`, `fare_product_id` |
| `fare_media.txt` | 4 | `fare_media_id`, `fare_media_name`, `fare_media_type` |
| `fare_products.txt` | 39 | `fare_product_id`, `fare_product_name`, `fare_media_id`, `amount`, `currency` |
| `fare_rules.txt` | 7,656 | `fare_id`, `origin_id`, `destination_id` |
| `feed_info.txt` | 1 | `feed_publisher_name`, `feed_publisher_url`, `feed_lang`, `feed_start_date`, `feed_end_date`, `feed_version`, `feed_contact_url` |
| `levels.txt` | 162 | `level_id`, `level_index`, `level_name` |
| `pathways.txt` | 510 | `pathway_id`, `from_stop_id`, `to_stop_id`, `pathway_mode`, `is_bidirectional`, `traversal_time` |
| `routes.txt` | 4 | `route_long_name`, `route_short_name`, `agency_id`, `route_desc`, `route_type`, `route_id`, `route_color`, `route_text_color` |
| `shapes.txt` | 4,641 | `shape_id`, `shape_pt_lat`, `shape_pt_lon`, `shape_pt_sequence`, `shape_dist_traveled` |
| `stop_areas.txt` | 182 | `area_id`, `stop_id` |
| `stop_times.txt` | 94,510 | `trip_id`, `arrival_time`, `departure_time`, `stop_id`, `stop_sequence`, `stop_headsign`, `shape_dist_traveled`, `timepoint` |
| `stops.txt` | 505 | `stop_name`, `parent_station`, `stop_code`, `zone_id`, `stop_id`, `stop_lat`, `stop_lon`, `location_type`, `wheelchair_boarding`, `level_id`, `platform_code` |
| `timeframes.txt` | 12 | `timeframe_group_id`, `start_time`, `end_time`, `service_id` |
| `transfers.txt` | 24 | `from_stop_id`, `to_stop_id`, `from_route_id`, `to_route_id`, `transfer_type`, `min_transfer_time` |
| `translations.txt` | 290 | `table_name`, `field_name`, `language`, `translation`, `record_id`, `field_value` |
| `trips.txt` | 4,168 | `route_id`, `service_id`, `trip_headsign`, `direction_id`, `shape_id`, `trip_id`, `wheelchair_accessible` |

---

## 3. Route Coverage

| `route_id` | Name | Description / Endpoints | Color |
| --- | --- | --- | --- |
| `PURPLE` | Purple | Whitefield (Kadugodi) – Challaghatta | `#8C2877` |
| `GREEN` | Green | Madavara – Silk Institute | `#009933` |
| `YELLOW` | Yellow | Rashtreeya Vidyalaya Road – Delta Electronics Bommasandra | `#FFDF00` |
| `PINK` | Pink | Kalena Agrahara – S.G. Palya (Suddagunte Palya) *(elevated section, via Jayadeva Hospital)* | `#FF49A7` |

- `calendar.txt` defines 4 service IDs (`weekday` Tue–Sat, `monday`, `holiday`, `sunday`), valid **`20261205`–`20271205`**.
- `transfers.txt` contains **24** interchange transfer records.
- `stops.txt` contains **505** rows covering parent stations, platforms, and entrances (`location_type` distinguishes them — import must filter to parent stations for map display and BMTC-to-Metro walk-transfer matching).

---

## 4. Documented Limitations & Data Quality Caveats

1. **Unofficial dataset:** Built from BMRCL website timetable images, a Deccan Herald press release for the Pink Line opening (Nov 14), and OpenStreetMap spatial data.
2. **Approximated intermediate stop timings:** Per the repository README, intermediate stop arrival/departure times are **approximated** from stop spacing, average dwell time, and average speed (expect discrepancies of a couple of minutes vs real ground operations).
3. **Incomplete short-loop trains:** BMRCL's published website timetables do not list all short-loop trains or their exact extents.
4. **ODbL Licence:** Requires explicit attribution and share-alike obligations if redistributed as an adapted database.
5. **Station-row granularity:** `stops.txt` includes 505 rows (stations + platforms + entrances), not 505 distinct Metro stations.

---

## 5. Recommended Import Strategy (Phase 3 Implementation)

1. Vendor a pinned snapshot of `gtfs/bmrcl.zip` (commit `b5c5a69`) into `data/raw/metro/` without modifying BMTC datasets.
2. Extract clean Parquet tables into `data/processed/metro/`:
   - `metro_routes.parquet` (4 lines with official colors)
   - `metro_stations.parquet` (filtered to parent stations `location_type == 1`)
   - `metro_shapes.parquet` (track geometry polylines for map overlay)
   - `metro_transfers.parquet` (interchanges from `transfers.txt`)
3. Compute **BMTC stop ↔ Metro station walk-transfer edges** (e.g. Haversine ≤ `500 m`) joining `data/processed/stops.parquet` with `metro_stations.parquet`.
4. Include ODbL attribution in the app and README.

