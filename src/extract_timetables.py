"""Dataset 3: Extract route metadata and timetable sync data via POST /routedetails."""
import argparse
import time
from datetime import datetime, timezone
import pandas as pd
import requests

from config import CLIENT_META, DEFAULT_HEADERS, ENDPOINTS, PROCESSED_DIR


def fetch_route_details_batch(route_ids: list[str]) -> dict:
    payload = {
        "location": {"lat": 12.91691, "lng": 77.62136},
        "meta": CLIENT_META,
        "routeIdsToVersionMap": {rid: 0 for rid in route_ids},
    }
    resp = requests.post(
        ENDPOINTS["route_details"],
        params={"isBackgroundSync": "false"},
        json=payload,
        headers=DEFAULT_HEADERS,
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json() or {}


def extract_timetables(limit: int = 100, batch_size: int = 25, delay_s: float = 0.5) -> pd.DataFrame:
    routes_path = PROCESSED_DIR / "routes.parquet"
    if not routes_path.exists():
        raise FileNotFoundError(f"Run extract_routes.py first to create {routes_path}")

    routes_df = pd.read_parquet(routes_path, columns=["route_id", "route_name"])
    route_ids = routes_df["route_id"].dropna().astype(str).tolist()
    if limit > 0:
        route_ids = route_ids[:limit]

    extracted_at = datetime.now(timezone.utc).isoformat()
    meta_rows = []
    trip_rows = []

    for i in range(0, len(route_ids), batch_size):
        batch = route_ids[i : i + batch_size]
        data = fetch_route_details_batch(batch)
        routes_resp = data.get("routes") or []
        global_version = data.get("version")

        for r in routes_resp:
            rid = r.get("routeId")
            static = r.get("staticData") or {}
            live = r.get("liveData") or {}
            tt = static.get("timeTable") or static.get("timetable") or {}

            meta_rows.append({
                "route_id": rid,
                "route_name": static.get("route_name"),
                "agency_name": static.get("agency_name"),
                "service_class": ",".join(static.get("specialFeatures") or []),
                "tt_sid": static.get("ttSid"),
                "version": r.get("version"),
                "global_version": global_version,
                "status": r.get("status"),
                "is_airport_route": live.get("isAirportRoute"),
                "is_premium_bus_route": live.get("isPremiumBusRoute"),
                "m_ticket_enabled": live.get("mTicketEnabled"),
                "has_timetable_data": bool(tt or static.get("trips")),
                "extracted_at": extracted_at,
            })

            # Capture timetable trips if present in staticData
            trips = static.get("trips") or []
            if isinstance(trips, list):
                for t in trips:
                    trip_rows.append({
                        "route_id": rid,
                        "trip_data": str(t)[:500],
                        "extracted_at": extracted_at,
                    })

        print(f"Processed batch {i // batch_size + 1} ({len(batch)} routes, returned {len(routes_resp)})")
        if delay_s > 0 and i + batch_size < len(route_ids):
            time.sleep(delay_s)

    meta_df = pd.DataFrame(meta_rows)
    out_meta = PROCESSED_DIR / "route_details_sync.parquet"
    meta_df.to_parquet(out_meta, index=False)
    print(f"Saved route details sync ({len(meta_df):,} rows) -> {out_meta}")

    if trip_rows:
        trips_df = pd.DataFrame(trip_rows)
        out_trips = PROCESSED_DIR / "timetables_raw_trips.parquet"
        trips_df.to_parquet(out_trips, index=False)
        print(f"Saved timetable trips ({len(trips_df):,} rows) -> {out_trips}")

    return meta_df


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=50, help="Max routes to sync (0 for all)")
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--delay", type=float, default=0.5)
    args = parser.parse_args()
    extract_timetables(limit=args.limit, batch_size=args.batch_size, delay_s=args.delay)

