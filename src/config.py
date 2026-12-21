"""Shared configuration for the Namma BMTC 2.0 data engineering pipeline."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"

BASE_URL = "https://production.zophop.com"
CITY = "bengaluru"

ENDPOINTS = {
    "routes_dir": f"{BASE_URL}/scheduler_v4/v4/{CITY}/routes/id",
    "stops_dir": f"{BASE_URL}/scheduler_v4/v4/{CITY}/stops/id",
    "route_details": f"{BASE_URL}/scheduler_v4/v5/{CITY}/routedetails",
    "socket_config": f"{BASE_URL}/configuration/crts/live/v2/cities/{CITY}",
    "seat_availability": f"{BASE_URL}/seat/availability",
}

DEFAULT_HEADERS = {
    "Accept": "application/json",
    "User-Agent": "okhttp/4.12.0",
}

CLIENT_META = {
    "androidModel": "generic-client",
    "androidVersionCode": 1340,
    "city": CITY,
    "language": "en",
    "osVersion": 35,
    "userId": "",
}

SOCKET_META = {
    "androidModel": "generic-client",
    "androidVersionCode": 1,
    "city": CITY,
    "language": "en",
    "osVersion": 35,
}

