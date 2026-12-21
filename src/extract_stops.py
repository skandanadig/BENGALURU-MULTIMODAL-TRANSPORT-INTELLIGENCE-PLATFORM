"""Dataset 2: Extract Stop Master from Namma BMTC 2.0 API."""
import json
from datetime import datetime, timezone
import pandas as pd
import requests

from config import DEFAULT_HEADERS, ENDPOINTS, PROCESSED_DIR, RAW_DIR


def extract_stops() -> pd.DataFrame:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    print("Fetching stops directory...")
    resp = requests.get(
        ENDPOINTS["stops_dir"],
        params={"mode": "bus"},
        headers=DEFAULT_HEADERS,
        timeout=90,
    )
    resp.raise_for_status()
    raw_stops = resp.json()
    if not isinstance(raw_stops, list):
        raise ValueError(f"Expected list from stops_dir, got {type(raw_stops)}")

    extracted_at = datetime.now(timezone.utc).isoformat()
    raw_path = RAW_DIR / "stops_raw.json"
    raw_path.write_bytes(resp.content)
    print(f"Saved raw stops ({len(raw_stops):,} records) -> {raw_path}")

    rows = []
    for s in raw_stops:
        kn_name = None
        locale_map = s.get("localeMap")
        if isinstance(locale_map, dict):
            kn_name = (locale_map.get("kn") or {}).get("stop_name")
        rows.append({
            "stop_id": s.get("stop_id"),
            "short_id": s.get("short_id"),
            "stop_name": s.get("stop_name"),
            "stop_name_kn": kn_name,
            "stop_lat": s.get("stop_lat"),
            "stop_lon": s.get("stop_lon"),
            "transport_type": s.get("transport_type"),
            "station_type": s.get("station_type"),
            "city": s.get("city"),
            "state_code": s.get("stateCode"),
            "rms_stage_id": s.get("rmsStageId"),
            "rms_stop_name": s.get("rmsStopName"),
            "extracted_at": extracted_at,
        })

    df = pd.DataFrame(rows).drop_duplicates(subset=["stop_id"]).reset_index(drop=True)
    out_parquet = PROCESSED_DIR / "stops.parquet"
    df.to_parquet(out_parquet, index=False)
    print(f"Saved processed stops ({len(df):,} rows) -> {out_parquet}")
    return df


if __name__ == "__main__":
    extract_stops()

