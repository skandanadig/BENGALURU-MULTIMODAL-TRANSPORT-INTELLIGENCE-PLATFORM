"""Phase 3: Static Namma Metro GTFS extractor and validator.

Source: https://github.com/Vonter/bmrcl-gtfs (commit b5c5a69)
Licence: ODC Open Database License (ODbL) — attribution required.
Note: Intermediate stop timings in the upstream GTFS are APPROXIMATED
(based on stop spacing, average dwell time, and average speed).
"""
import io
import json
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from config import DATA_DIR, PROCESSED_DIR, RAW_DIR

SOURCE_REPO = "https://github.com/Vonter/bmrcl-gtfs"
SOURCE_COMMIT = "b5c5a69"
SOURCE_LICENCE = "ODbL-1.0"

METRO_RAW_ZIP = RAW_DIR / "metro" / "bmrcl.zip"
METRO_OUT_DIR = PROCESSED_DIR / "metro"

# Generous Bengaluru metropolitan bounding box for plausibility checks
BLR_LAT_MIN, BLR_LAT_MAX = 12.6, 13.4
BLR_LON_MIN, BLR_LON_MAX = 77.2, 78.0


def _read_gtfs_csv(zf: zipfile.ZipFile, name: str) -> pd.DataFrame:
    with zf.open(name) as f:
        return pd.read_csv(io.TextIOWrapper(f, encoding="utf-8-sig"), dtype=str)


def extract_and_validate() -> dict[str, Any]:
    if not METRO_RAW_ZIP.exists():
        raise FileNotFoundError(f"Missing raw Metro GTFS zip: {METRO_RAW_ZIP}")

    METRO_OUT_DIR.mkdir(parents=True, exist_ok=True)
    extracted_at = datetime.now(timezone.utc).isoformat()

    with zipfile.ZipFile(METRO_RAW_ZIP, "r") as zf:
        routes_df = _read_gtfs_csv(zf, "routes.txt")
        stops_df = _read_gtfs_csv(zf, "stops.txt")
        trips_df = _read_gtfs_csv(zf, "trips.txt")
        stop_times_df = _read_gtfs_csv(zf, "stop_times.txt")
        shapes_df = _read_gtfs_csv(zf, "shapes.txt")
        transfers_df = _read_gtfs_csv(zf, "transfers.txt")
        calendar_df = _read_gtfs_csv(zf, "calendar.txt")

    # 1. Metro lines
    lines = routes_df.copy()
    lines["source_repo"] = SOURCE_REPO
    lines["source_commit"] = SOURCE_COMMIT
    lines["licence"] = SOURCE_LICENCE
    lines["extracted_at"] = extracted_at
    lines.to_parquet(METRO_OUT_DIR / "metro_lines.parquet", index=False)

    # 2. Physical stations (location_type == '1')
    stops_df["stop_lat"] = pd.to_numeric(stops_df["stop_lat"], errors="coerce")
    stops_df["stop_lon"] = pd.to_numeric(stops_df["stop_lon"], errors="coerce")
    stations = stops_df[stops_df["location_type"] == "1"].copy().reset_index(drop=True)
    stations["source_repo"] = SOURCE_REPO
    stations["source_commit"] = SOURCE_COMMIT
    stations["licence"] = SOURCE_LICENCE
    stations["extracted_at"] = extracted_at
    stations.to_parquet(METRO_OUT_DIR / "metro_stations.parquet", index=False)

    # Map platform/child stop_id -> parent physical station stop_id
    stop_to_parent = {}
    for _, row in stops_df.iterrows():
        sid = row["stop_id"]
        parent = row["parent_station"]
        if pd.notna(parent) and str(parent).strip():
            stop_to_parent[sid] = str(parent).strip()
        elif row["location_type"] == "1":
            stop_to_parent[sid] = sid

    # 3. Direction-specific canonical station sequences per (route_id, direction_id)
    stop_times_df["stop_sequence_num"] = pd.to_numeric(stop_times_df["stop_sequence"], errors="coerce")
    trip_lens = stop_times_df.groupby("trip_id").size().rename("n_stops")
    trips_with_len = trips_df.merge(trip_lens, on="trip_id", how="left")

    seq_rows = []
    for (rid, did), grp in trips_with_len.groupby(["route_id", "direction_id"]):
        best_trip = grp.sort_values("n_stops", ascending=False).iloc[0]
        t_st = stop_times_df[stop_times_df["trip_id"] == best_trip["trip_id"]].sort_values("stop_sequence_num")
        for seq_idx, (_, st) in enumerate(t_st.iterrows()):
            raw_sid = st["stop_id"]
            phys_sid = stop_to_parent.get(raw_sid, raw_sid)
            seq_rows.append({
                "route_id": rid,
                "direction_id": did,
                "shape_id": best_trip.get("shape_id"),
                "trip_headsign": best_trip.get("trip_headsign"),
                "station_sequence": seq_idx,
                "station_id": phys_sid,
                "platform_stop_id": raw_sid,
            })
    line_stations = pd.DataFrame(seq_rows)
    line_stations.to_parquet(METRO_OUT_DIR / "metro_line_stations.parquet", index=False)

    # 4. Interchange stations (physical stations served by > 1 distinct route_id)
    st_lines = (
        line_stations.groupby("station_id")["route_id"]
        .apply(lambda s: sorted(set(s)))
        .reset_index()
    )
    interchanges = st_lines[st_lines["route_id"].apply(len) > 1].copy()
    st_names = stations.set_index("stop_id")["stop_name"].to_dict()
    interchanges["station_name"] = interchanges["station_id"].map(st_names)
    interchanges["lines"] = interchanges["route_id"].apply(lambda x: ",".join(x))
    interchanges["line_count"] = interchanges["route_id"].apply(len)
    interchanges = interchanges[["station_id", "station_name", "lines", "line_count"]].reset_index(drop=True)
    interchanges.to_parquet(METRO_OUT_DIR / "metro_interchanges.parquet", index=False)

    # 5. Track geometry (shapes.txt)
    shapes_df["shape_pt_lat"] = pd.to_numeric(shapes_df["shape_pt_lat"], errors="coerce")
    shapes_df["shape_pt_lon"] = pd.to_numeric(shapes_df["shape_pt_lon"], errors="coerce")
    shapes_df["shape_pt_sequence"] = pd.to_numeric(shapes_df["shape_pt_sequence"], errors="coerce")
    shapes_df.to_parquet(METRO_OUT_DIR / "metro_shapes.parquet", index=False)

    # 6. Raw transfers & calendar preserved verbatim
    transfers_df.to_parquet(METRO_OUT_DIR / "metro_transfers_raw.parquet", index=False)
    calendar_df.to_parquet(METRO_OUT_DIR / "metro_calendar.parquet", index=False)

    # 7. Validation checks
    station_ids = set(stations["stop_id"])
    missing_coords = int((stations["stop_lat"].isna() | stations["stop_lon"].isna()).sum())
    dup_station_ids = int(stations.duplicated(subset=["stop_id"]).sum())
    oob_stations = int(
        (
            (stations["stop_lat"] < BLR_LAT_MIN)
            | (stations["stop_lat"] > BLR_LAT_MAX)
            | (stations["stop_lon"] < BLR_LON_MIN)
            | (stations["stop_lon"] > BLR_LON_MAX)
        ).sum()
    )
    invalid_ls_station_ids = int((~line_stations["station_id"].isin(station_ids)).sum())
    valid_route_ids = set(lines["route_id"])
    invalid_ls_route_ids = int((~line_stations["route_id"].isin(valid_route_ids)).sum())
    invalid_shape_coords = int((shapes_df["shape_pt_lat"].isna() | shapes_df["shape_pt_lon"].isna()).sum())

    # Check sequence contiguity per (route_id, direction_id)
    non_contig = []
    for (rid, did), grp in line_stations.groupby(["route_id", "direction_id"]):
        seqs = grp["station_sequence"].tolist()
        if seqs != list(range(len(seqs))):
            non_contig.append(f"{rid}:{did}")

    meta = {
        "source_repo": SOURCE_REPO,
        "source_commit": SOURCE_COMMIT,
        "licence": SOURCE_LICENCE,
        "extracted_at_utc": extracted_at,
        "timetable_caveat": "Intermediate stop timings are approximated in upstream GTFS (stop spacing, average dwell time, average speed). Short-loop services may be incomplete.",
        "counts": {
            "metro_lines": len(lines),
            "physical_stations": len(stations),
            "total_gtfs_stop_rows": len(stops_df),
            "line_station_sequence_rows": len(line_stations),
            "interchange_stations": len(interchanges),
            "shape_points": len(shapes_df),
            "distinct_shapes": int(shapes_df["shape_id"].nunique()),
            "raw_transfers": len(transfers_df),
            "calendars": len(calendar_df),
            "trips_in_source": len(trips_df),
            "stop_times_in_source": len(stop_times_df),
        },
        "validation": {
            "missing_station_coords": missing_coords,
            "duplicate_station_ids": dup_station_ids,
            "out_of_bounds_stations": oob_stations,
            "invalid_line_station_ids": invalid_ls_station_ids,
            "invalid_line_route_ids": invalid_ls_route_ids,
            "non_contiguous_sequences": non_contig,
            "invalid_shape_coords": invalid_shape_coords,
        },
        "interchanges": interchanges.to_dict("records"),
    }
    (METRO_OUT_DIR / "metro_metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


if __name__ == "__main__":
    result = extract_and_validate()
    print(json.dumps(result, indent=2))

