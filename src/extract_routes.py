"""Dataset 1: Extract Route Master and Route-Stop Sequence from Namma BMTC 2.0 API."""
import json
from datetime import datetime, timezone
import pandas as pd
import requests

from config import DEFAULT_HEADERS, ENDPOINTS, PROCESSED_DIR, RAW_DIR


def extract_routes(reuse_raw: bool = True) -> tuple[pd.DataFrame, pd.DataFrame]:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    raw_path = RAW_DIR / "routes_raw.json"
    if reuse_raw and raw_path.exists() and raw_path.stat().st_size > 1_000_000:
        print(f"Reusing cached raw routes file: {raw_path} ({raw_path.stat().st_size:,} bytes)")
    else:
        print("Downloading full BMTC routes directory (~130 MB)...")
        with requests.get(
            ENDPOINTS["routes_dir"],
            params={"mode": "bus"},
            headers=DEFAULT_HEADERS,
            stream=True,
            timeout=180,
        ) as resp:
            resp.raise_for_status()
            total = 0
            with raw_path.open("wb") as f:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)
                        total += len(chunk)
        print(f"Saved raw routes ({total:,} bytes) -> {raw_path}")

    print("Parsing routes JSON...")
    with raw_path.open("r", encoding="utf-8") as f:
        raw_routes = json.load(f)

    extracted_at = datetime.now(timezone.utc).isoformat()
    route_rows = []
    route_stop_rows = []

    for r in raw_routes:
        route_id = r.get("route_id")
        stop_seq = r.get("stopSequenceWithDetails") or []
        first_stop = stop_seq[0] if stop_seq else {}
        last_stop = stop_seq[-1] if stop_seq else {}
        spf = r.get("spf") or []

        route_rows.append({
            "route_id": route_id,
            "reverse_route_id": r.get("reverse_routeId"),
            "route_name": r.get("route_name"),
            "internal_name": r.get("internalName"),
            "direction": r.get("direction"),
            "agency_name": r.get("agency_name"),
            "transport_type": r.get("transport_type"),
            "station_type": r.get("station_type"),
            "service_class": ",".join(str(x) for x in spf) if isinstance(spf, list) else str(spf),
            "start_stop_id": first_stop.get("stop_id"),
            "start_stop_name": first_stop.get("stop_name"),
            "end_stop_id": last_stop.get("stop_id"),
            "end_stop_name": last_stop.get("stop_name"),
            "stop_count": len(stop_seq),
            "total_distance_m": r.get("totalDistance"),
            "polyline": r.get("polyline"),
            "tt_type": r.get("tt_type"),
            "tt_status": r.get("ttStatus"),
            "tt_sid": r.get("ttSid"),
            "short_trip_enabled": r.get("shortTripEnabled"),
            "is_airport_route": r.get("isAirportRoute"),
            "is_premium_bus_route": r.get("isPremiumBusRoute"),
            "is_free_ride": r.get("isFreeRide"),
            "m_ticket_enabled": r.get("mTicketEnabled"),
            "extracted_at": extracted_at,
        })

        for idx, s in enumerate(stop_seq):
            route_stop_rows.append({
                "route_id": route_id,
                "stop_sequence": idx,
                "stop_id": s.get("stop_id"),
                "stop_name": s.get("stop_name"),
                "stop_lat": s.get("stop_lat"),
                "stop_lon": s.get("stop_lon"),
            })

    routes_df = pd.DataFrame(route_rows).drop_duplicates(subset=["route_id"]).reset_index(drop=True)
    route_stops_df = pd.DataFrame(route_stop_rows)

    routes_out = PROCESSED_DIR / "routes.parquet"
    route_stops_out = PROCESSED_DIR / "route_stops.parquet"
    routes_df.to_parquet(routes_out, index=False)
    route_stops_df.to_parquet(route_stops_out, index=False)

    print(f"Saved routes ({len(routes_df):,} rows) -> {routes_out}")
    print(f"Saved route_stops ({len(route_stops_df):,} rows) -> {route_stops_out}")
    return routes_df, route_stops_df


if __name__ == "__main__":
    extract_routes()

