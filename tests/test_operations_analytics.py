"""Unit tests for operations_analytics (bus bunching & live speed)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from operations_analytics import classify_speed, compute_bus_bunching


def test_bus_bunching_detects_close_pair():
    vehicles = [
        {"vehicle_number": "V1", "subscribed_route_id": "R1", "latitude": 12.9716, "longitude": 77.5946, "freshness": "fresh"},
        {"vehicle_number": "V2", "subscribed_route_id": "R1", "latitude": 12.9722, "longitude": 77.5946, "freshness": "fresh"},  # ~67 m away
        {"vehicle_number": "V3", "subscribed_route_id": "R1", "latitude": 12.9900, "longitude": 77.5946, "freshness": "fresh"},  # >2 km away
    ]
    res = compute_bus_bunching(vehicles, max_bunch_distance_m=300.0)
    assert res["routes_with_bunching"] == 1
    assert res["total_bunching_pairs"] == 1
    assert res["routes"][0]["min_gap_m"] < 100.0


def test_classify_speed_thresholds():
    assert classify_speed(5.0) == "heavy_congestion"
    assert classify_speed(15.0) == "slow"
    assert classify_speed(25.0) == "free_flow"
    assert classify_speed(0.0, is_halted=True) == "halted"
    assert classify_speed(None) == "unknown"

