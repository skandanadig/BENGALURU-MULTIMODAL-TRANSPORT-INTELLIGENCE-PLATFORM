"""Unit tests for Phase 6.1.1 historical GPS & crowding cleaning pipeline."""
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from historical_data_pipeline import clean_crowding, clean_gps, evaluate_backward_join


def test_clean_gps_dedup_timestamps_and_coords():
    df = pd.DataFrame([
        # Valid row
        {"vehicle_number": "KA01F1", "latitude": 12.97, "longitude": 77.59,
         "telemetry_timestamp": "2026-12-22T09:00:00Z", "received_at": "2026-12-22T09:00:05Z",
         "subscribed_route_id": "R1"},
        # Exact duplicate with later received_at (should be dropped)
        {"vehicle_number": "KA01F1", "latitude": 12.97, "longitude": 77.59,
         "telemetry_timestamp": "2026-12-22T09:00:00Z", "received_at": "2026-12-22T09:00:10Z",
         "subscribed_route_id": "R1"},
        # Invalid coord (0, 0)
        {"vehicle_number": "KA01F2", "latitude": 0.0, "longitude": 0.0,
         "telemetry_timestamp": "2026-12-22T09:00:00Z", "received_at": "2026-12-22T09:00:05Z",
         "subscribed_route_id": "R1"},
        # Stale timestamp (>600s old)
        {"vehicle_number": "KA01F3", "latitude": 12.97, "longitude": 77.59,
         "telemetry_timestamp": "2026-12-22T08:00:00Z", "received_at": "2026-12-22T09:00:05Z",
         "subscribed_route_id": "R1"},
        # Impossible GPS jump (~30 km in 10s)
        {"vehicle_number": "KA01F1", "latitude": 13.25, "longitude": 77.59,
         "telemetry_timestamp": "2026-12-22T09:00:10Z", "received_at": "2026-12-22T09:00:12Z",
         "subscribed_route_id": "R1"},
    ])
    cleaned, stats = clean_gps(df)
    assert len(cleaned) == 1
    assert stats["dropped_invalid_coords"] == 1
    assert stats["dropped_stale_ts"] == 1
    assert stats["dropped_duplicates"] == 1
    assert stats["dropped_gps_jumps"] == 1


def test_clean_crowding_preserves_unknown_and_dedups():
    df = pd.DataFrame([
        {"vehicle_number": "KA01F1", "crowding_status": "unknown",
         "observed_at": "2026-12-22T09:00:00Z", "received_at": "2026-12-22T09:00:01Z"},
        {"vehicle_number": "KA01F1", "crowding_status": "seats_available",
         "observed_at": "2026-12-22T09:00:00Z", "received_at": "2026-12-22T09:00:05Z"},
        {"vehicle_number": "KA01F2", "crowding_status": "overcrowded",
         "observed_at": "2026-12-22T09:01:00Z", "received_at": "2026-12-22T09:01:01Z"},
    ])
    cleaned, stats = clean_crowding(df)
    assert len(cleaned) == 2
    assert stats["dropped_duplicates"] == 1
    assert stats["conflicting_duplicate_keys"] == 1
    assert "unknown" in stats["class_distribution"]
    assert "overcrowded" in stats["class_distribution"]


def test_backward_join_prevents_future_crowding_leakage():
    gps = pd.DataFrame([
        {"vehicle_number": "KA01F1", "tel_ts": pd.Timestamp("2026-12-22T09:00:00Z")},
    ])
    # Crowding observation is in the FUTURE relative to GPS
    crd = pd.DataFrame([
        {"vehicle_number": "KA01F1", "obs_ts": pd.Timestamp("2026-12-22T09:00:30Z"), "crowding_status": "overcrowded"},
    ])
    res = evaluate_backward_join(gps, crd, tolerance_seconds=180.0)
    assert res["matched_rows"] == 0
    assert res["unmatched_rows"] == 1

