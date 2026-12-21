"""Quick connectivity probe for the prioritized public BMTC API endpoints."""
import json
import urllib.parse
import requests

from config import DEFAULT_HEADERS, ENDPOINTS, CLIENT_META, SOCKET_META, CITY


def probe_socket_config() -> dict:
    meta_str = json.dumps(SOCKET_META, separators=(",", ":"))
    resp = requests.get(
        ENDPOINTS["socket_config"],
        params={"meta": meta_str},
        headers=DEFAULT_HEADERS,
        timeout=20,
    )
    print(f"[socket_config] HTTP {resp.status_code}")
    if resp.ok:
        data = resp.json()
        conn = (data or {}).get("connection", {})
        print(f"  baseUrl={conn.get('baseUrl')} path={conn.get('path')}")
        return data
    print(f"  body={resp.text[:300]}")
    return {}


def probe_stops() -> list:
    resp = requests.get(
        ENDPOINTS["stops_dir"],
        params={"mode": "bus"},
        headers=DEFAULT_HEADERS,
        timeout=60,
    )
    print(f"[stops_dir] HTTP {resp.status_code} ({len(resp.content):,} bytes)")
    if resp.ok:
        data = resp.json()
        if isinstance(data, list):
            print(f"  count={len(data):,} sample={data[0] if data else None}")
            return data
    else:
        print(f"  body={resp.text[:300]}")
    return []


def probe_routes_head() -> None:
    resp = requests.get(
        ENDPOINTS["routes_dir"],
        params={"mode": "bus"},
        headers=DEFAULT_HEADERS,
        stream=True,
        timeout=30,
    )
    print(f"[routes_dir] HTTP {resp.status_code} content-length={resp.headers.get('Content-Length')}")
    chunk = next(resp.iter_content(chunk_size=512), b"")
    print(f"  preview={chunk[:200]!r}")
    resp.close()


def probe_route_details(route_id: str = "WflFF29b") -> dict:
    payload = {
        "location": {"lat": 12.91691, "lng": 77.62136},
        "meta": CLIENT_META,
        "routeIdsToVersionMap": {route_id: 0},
    }
    resp = requests.post(
        ENDPOINTS["route_details"],
        params={"isBackgroundSync": "false"},
        json=payload,
        headers=DEFAULT_HEADERS,
        timeout=20,
    )
    print(f"[route_details] HTTP {resp.status_code} ({len(resp.content):,} bytes)")
    if resp.ok:
        data = resp.json()
        print(f"  routes={len((data or {}).get('routes', []))} version={(data or {}).get('version')}")
        return data
    print(f"  body={resp.text[:300]}")
    return {}


def probe_seat_availability() -> dict:
    headers = {**DEFAULT_HEADERS, "mode": "2"}
    payload = {
        "deviceId": "generic-client",
        "cityId": CITY,
        "maxDelay": 60,
        "mode": 2,
        "occupancyFactor": 100,
        "vehicle": [
            {"number": "KA51AJ8574"},
            {"number": "KA57F3362"},
        ],
    }
    resp = requests.post(
        ENDPOINTS["seat_availability"],
        json=payload,
        headers=headers,
        timeout=20,
    )
    print(f"[seat_availability] HTTP {resp.status_code} ({len(resp.content):,} bytes)")
    if resp.ok:
        data = resp.json()
        print(f"  sample={str(data)[:300]}")
        return data
    print(f"  body={resp.text[:300]}")
    return {}


if __name__ == "__main__":
    print("Probing Namma BMTC 2.0 public endpoints...\n")
    for fn in (
        probe_socket_config,
        probe_stops,
        probe_routes_head,
        probe_route_details,
        probe_seat_availability,
    ):
        try:
            fn()
        except Exception as exc:
            print(f"[{fn.__name__}] ERROR: {exc}")
        print()

