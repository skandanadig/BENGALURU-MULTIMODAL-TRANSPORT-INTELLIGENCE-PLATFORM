"""Unit tests for Stage 1 route aggregation & coverage intelligence."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from network_analytics import compute_route_aggregations


def test_route_aggregations_counts_and_rankings():
    configured = ["R1", "R2", "R3"]
    vehicles = [
        {"vehicle_number": "V1", "subscribed_route_id": "R1", "latitude": 12.97, "longitude": 77.59,
         "freshness": "fresh", "telemetry_timestamp": "2026-12-22T10:00:00Z"},
        {"vehicle_number": "V2", "subscribed_route_id": "R1", "latitude": 12.98, "longitude": 77.60,
         "freshness": "delayed", "telemetry_timestamp": "2026-12-22T10:01:00Z"},
        {"vehicle_number": "V3", "subscribed_route_id": "R2", "latitude": 0.0, "longitude": 0.0,
         "freshness": "stale", "telemetry_timestamp": "2026-12-22T09:50:00Z"},
    ]
    crowding = {
        "V1": {"crowding_status": "overcrowded"},
        "V2": {"crowding_status": "seats_available"},
        "V3": {"crowding_status": "unknown"},
    }
    res = compute_route_aggregations(configured, vehicles, crowding, {"R1": "500-D", "R2": "KIA-8", "R3": "G-4"})
    assert res["summary"]["configured_routes"] == 3
    assert res["summary"]["routes_with_observations"] == 2
    assert res["summary"]["routes_with_fresh_observations"] == 1
    assert res["summary"]["routes_with_no_observations"] == 1

    r1 = next(r for r in res["routes"] if r["route_id"] == "R1")
    assert r1["active_vehicles"] == 2
    assert r1["fresh_gps"] == 1
    assert r1["delayed_gps"] == 1
    assert r1["overcrowded"] == 1
    assert r1["seats_available"] == 1
    assert r1["unknown_crowding"] == 0
    assert r1["latest_observation_at"] == "2026-12-22T10:01:00Z"

    r2 = next(r for r in res["routes"] if r["route_id"] == "R2")
    assert r2["no_usable_gps"] == 1
    assert r2["unknown_crowding"] == 1

