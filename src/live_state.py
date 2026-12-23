"""Lightweight atomic file-backed live state store for cross-process IPC.

Allows the BMTC live collector process (Engine.IO 3) and the FastAPI + NiceGUI
server process (NiceGUI 3 / Engine.IO 4) to share real-time vehicle state
without Redis, PostgreSQL, or Kafka.

Guarantees:
- Atomic writes via temp-file + os.replace() in the same directory
- Rejects out-of-order telemetry (older `telemetry_timestamp_ms` cannot overwrite newer)
- Preserves independent GPS and crowding timestamps
- Never fabricates missing values or treats `subscribed_route_id` as verified route identity
"""
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from config import PROCESSED_DIR

LIVE_STATE_PATH = PROCESSED_DIR / "live_state.json"


class LiveStateStore:
    def __init__(self, path: Path = LIVE_STATE_PATH, min_flush_interval_s: float = 2.0):
        self.path = path
        self.min_flush_interval_s = min_flush_interval_s
        self.vehicles: dict[str, dict[str, Any]] = {}
        self.crowding: dict[str, dict[str, Any]] = {}
        self.meta: dict[str, Any] = {
            "run_tag": None,
            "collector_started_at": None,
            "collector_heartbeat_at": None,
            "last_telemetry_timestamp": None,
            "last_crowding_response_timestamp": None,
            "last_successful_checkpoint": None,
            "subscribed_route_count": 0,
            "reconnect_count": 0,
            "api_failure_count": 0,
        }
        self._last_flush = 0.0
        self.out_of_order_rejected = 0

    def update_vehicle(self, obs: dict[str, Any]) -> bool:
        """Update latest position for a vehicle. Returns False if rejected as out-of-order."""
        vno = obs.get("vehicle_number")
        if not vno:
            return False

        new_ts = obs.get("telemetry_timestamp_ms")
        existing = self.vehicles.get(vno)
        if existing is not None:
            old_ts = existing.get("telemetry_timestamp_ms")
            if new_ts is not None and old_ts is not None:
                try:
                    if int(new_ts) < int(old_ts):
                        self.out_of_order_rejected += 1
                        return False
                except (TypeError, ValueError):
                    pass

        self.vehicles[vno] = {
            "vehicle_number": vno,
            "latitude": obs.get("latitude"),
            "longitude": obs.get("longitude"),
            "bearing": obs.get("bearing"),
            "eta_seconds": obs.get("eta_seconds"),
            "is_halted": obs.get("is_halted"),
            "subscribed_route_id": obs.get("subscribed_route_id"),
            "route_association_source": "socket_subscription_only",
            "next_stop_id": obs.get("next_stop_id"),
            "previous_stop_id": obs.get("previous_stop_id"),
            "terminal_stop_id": obs.get("terminal_stop_id"),
            "telemetry_timestamp": obs.get("telemetry_timestamp"),
            "telemetry_timestamp_ms": new_ts,
            "received_at": obs.get("received_at"),
        }
        if obs.get("telemetry_timestamp"):
            self.meta["last_telemetry_timestamp"] = obs["telemetry_timestamp"]
        return True

    def update_crowding(self, obs: dict[str, Any]) -> None:
        vno = obs.get("vehicle_number")
        if not vno:
            return
        self.crowding[vno] = {
            "vehicle_number": vno,
            "crowding_status": obs.get("crowding_status") or "unknown",
            "crowding_status_raw": obs.get("crowding_status_raw"),
            "observed_at": obs.get("observed_at"),
            "request_timestamp": obs.get("request_timestamp"),
            "response_timestamp": obs.get("response_timestamp"),
            "api_status": obs.get("api_status"),
            "source": obs.get("source"),
        }
        if obs.get("response_timestamp"):
            self.meta["last_crowding_response_timestamp"] = obs["response_timestamp"]

    def flush(self, force: bool = False) -> bool:
        now = time.time()
        if not force and (now - self._last_flush) < self.min_flush_interval_s:
            return False
        self._last_flush = now
        self.meta["collector_heartbeat_at"] = datetime.now(timezone.utc).isoformat()
        self.meta["out_of_order_rejected"] = self.out_of_order_rejected

        payload = {
            "schema_version": 1,
            "meta": self.meta,
            "vehicles": list(self.vehicles.values()),
            "crowding": list(self.crowding.values()),
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload), encoding="utf-8")
        tmp.replace(self.path)
        return True


_live_state_cache: dict[str, tuple[tuple[int, int], dict[str, Any]]] = {}


def read_live_state(path: Path = LIVE_STATE_PATH) -> Optional[dict[str, Any]]:
    if not path.exists():
        return None
    try:
        st = path.stat()
        sig = (st.st_mtime_ns, st.st_size)
        key = str(path)
        cached = _live_state_cache.get(key)
        if cached is not None and cached[0] == sig:
            return cached[1]
        data = json.loads(path.read_text(encoding="utf-8"))
        _live_state_cache[key] = (sig, data)
        return data
    except (OSError, json.JSONDecodeError):
        return None

