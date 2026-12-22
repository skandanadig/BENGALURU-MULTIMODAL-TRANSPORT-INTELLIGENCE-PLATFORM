"""Official Namma Metro schedule intelligence engine (Asia/Kolkata / IST).

Reads the extracted official BMRCL timetable Parquet dataset:
    data/processed/metro/official_timetable/metro_timetable.parquet

Does NOT simulate train positions, fabricate departure times, or extrapolate
the deferred PINK Line. All outputs represent published schedule context only:
    OFFICIAL SCHEDULE — NOT LIVE TRAIN TELEMETRY
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from config import PROCESSED_DIR

IST = timezone(timedelta(hours=5, minutes=30), name="IST")
TIMETABLE_PARQUET = PROCESSED_DIR / "metro" / "official_timetable" / "metro_timetable.parquet"
AVAILABLE_LINES = ["PURPLE", "GREEN", "YELLOW"]
UNAVAILABLE_LINES = ["PINK"]
DISCLAIMER = "OFFICIAL SCHEDULE — NOT LIVE TRAIN TELEMETRY"

_CACHE: Optional[pd.DataFrame] = None


def _load_df() -> pd.DataFrame:
    global _CACHE
    if _CACHE is not None:
        return _CACHE
    if not TIMETABLE_PARQUET.exists():
        return pd.DataFrame()
    _CACHE = pd.read_parquet(TIMETABLE_PARQUET)
    return _CACHE


def to_ist(at_dt: Optional[datetime] = None) -> datetime:
    if at_dt is None:
        return datetime.now(IST)
    if at_dt.tzinfo is None:
        return at_dt.replace(tzinfo=IST)
    return at_dt.astimezone(IST)


def service_day_for_dt(dt_ist: datetime) -> str:
    wd = dt_ist.weekday()  # 0=Mon .. 6=Sun
    if wd == 0:
        return "MONDAY"
    if 1 <= wd <= 4:
        return "TUESDAY_FRIDAY"
    if wd == 5:
        return "SATURDAY"
    return "SUNDAY"


def _parse_hhmm(value: Any) -> Optional[int]:
    """Return minutes since midnight (0..1439) or None if invalid."""
    if not value or not isinstance(value, str) or ":" not in value:
        return None
    parts = value.strip().split(":")
    if len(parts) != 2:
        return None
    try:
        h, m = int(parts[0]), int(parts[1])
        if 0 <= h <= 23 and 0 <= m <= 59:
            return h * 60 + m
    except ValueError:
        return None
    return None


def _in_range(now_min: int, start_min: Optional[int], end_min: Optional[int]) -> bool:
    if start_min is None or end_min is None:
        return False
    if start_min <= end_min:
        return start_min <= now_min < end_min
    # Handles ranges crossing midnight (e.g. 23:30 - 00:30)
    return now_min >= start_min or now_min < end_min


def _clean(val: Any) -> Any:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    return val


def get_line_schedule(line_id: str, at_dt: Optional[datetime] = None) -> dict[str, Any]:
    lid = line_id.upper()
    dt_ist = to_ist(at_dt)
    sday = service_day_for_dt(dt_ist)
    now_min = dt_ist.hour * 60 + dt_ist.minute

    base = {
        "line_id": lid,
        "bengaluru_timestamp": dt_ist.isoformat(),
        "weekday": dt_ist.strftime("%A"),
        "service_day": sday,
        "disclaimer": DISCLAIMER,
        "source": "official_bmrcl_timetable_images",
    }

    if lid == "PINK":
        return {
            **base,
            "timetable_available": False,
            "operating_status": "unavailable",
            "active_frequency_bands": [],
            "active_peak_bands": [],
            "short_loop_departures": [],
            "limitations": ["PINK Line official timetable is deferred and unavailable; no values extrapolated."],
        }

    df = _load_df()
    if df.empty:
        return {
            **base,
            "timetable_available": False,
            "operating_status": "unavailable",
            "active_frequency_bands": [],
            "active_peak_bands": [],
            "short_loop_departures": [],
            "limitations": ["Official timetable dataset file is unavailable."],
        }

    if lid not in AVAILABLE_LINES:
        raise ValueError(f"Unknown Metro line_id '{line_id}'. Available: {AVAILABLE_LINES}")

    sub = df[(df["line_id"] == lid) & (df["service_day"] == sday)]
    active_freq = []
    active_peak = []
    short_loops = []

    for _, row in sub.iterrows():
        rt = row.get("record_type")
        if rt == "short_loop_departure":
            short_loops.append({
                "origin_station": _clean(row.get("origin_station")),
                "destination_station": _clean(row.get("destination_station")),
                "departure_time": _clean(row.get("start_time")),
                "notes": _clean(row.get("notes")),
            })
            continue

        s_min = _parse_hhmm(row.get("start_time"))
        e_min = _parse_hhmm(row.get("end_time"))
        if _in_range(now_min, s_min, e_min):
            item = {
                "origin_station": _clean(row.get("origin_station")),
                "destination_station": _clean(row.get("destination_station")),
                "start_time": _clean(row.get("start_time")),
                "end_time": _clean(row.get("end_time")),
                "frequency_raw": _clean(row.get("frequency_raw")),
                "notes": _clean(row.get("notes")),
            }
            if rt == "peak_frequency_band":
                active_peak.append(item)
            else:
                active_freq.append(item)

    in_service = bool(active_freq or active_peak)
    return {
        **base,
        "timetable_available": True,
        "operating_status": "in_published_service" if in_service else "outside_published_service",
        "active_frequency_bands": active_freq,
        "active_peak_bands": active_peak,
        "short_loop_departures": short_loops,
        "limitations": [
            "Published frequency bands only; individual train departures and live positions are not inferred.",
            "Holiday-specific overrides are not encoded in the source timetable images.",
        ],
    }


def get_current_service_context(at_dt: Optional[datetime] = None) -> dict[str, Any]:
    dt_ist = to_ist(at_dt)
    sday = service_day_for_dt(dt_ist)
    lines = [get_line_schedule(lid, at_dt=dt_ist) for lid in AVAILABLE_LINES + UNAVAILABLE_LINES]
    any_active = any(l["operating_status"] == "in_published_service" for l in lines)
    return {
        "bengaluru_timestamp": dt_ist.isoformat(),
        "weekday": dt_ist.strftime("%A"),
        "service_day": sday,
        "available_lines": AVAILABLE_LINES,
        "unavailable_lines": UNAVAILABLE_LINES,
        "overall_published_status": "in_published_service" if any_active else "outside_published_service",
        "disclaimer": DISCLAIMER,
        "lines": lines,
    }

