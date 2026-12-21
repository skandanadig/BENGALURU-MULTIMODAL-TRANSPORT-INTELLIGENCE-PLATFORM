"""Dataset 4: Stream live BMTC vehicle telemetry via Socket.IO (Engine.IO 3).

- Preserves unmodified raw messages in append-only JSONL under data/raw/
- Parses snapshot and incremental formats via parse_live_telemetry.py
- Saves normalized observations to date-partitioned Parquet under data/processed/live_positions/
- Never overwrites existing raw captures

Requires Engine.IO 3 compatible client:
    pip install "python-socketio[client]<5"
"""
import argparse
import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests

from config import DEFAULT_HEADERS, ENDPOINTS, RAW_DIR, SOCKET_META
from parse_live_telemetry import parse_events, save_partitioned_parquet

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def get_socket_config() -> dict:
    meta_str = json.dumps(SOCKET_META, separators=(",", ":"))
    resp = requests.get(
        ENDPOINTS["socket_config"],
        params={"meta": meta_str},
        headers=DEFAULT_HEADERS,
        timeout=20,
    )
    resp.raise_for_status()
    return resp.json() or {}


def stream_routes(route_ids: list[str], duration_s: int = 30) -> None:
    import socketio  # type: ignore

    cfg = get_socket_config()
    conn = cfg.get("connection", {})
    base_url = conn["baseUrl"]
    socketio_path = conn["path"].lstrip("/")

    run_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    raw_jsonl = RAW_DIR / f"live_raw_{run_tag}.jsonl"

    events: list[dict] = []
    sio = socketio.Client(reconnection=True, reconnection_attempts=5, reconnection_delay=2)

    @sio.event
    def connect():
        logger.info("Connected to %s/%s (sid=%s)", base_url, socketio_path, sio.sid)
        for rid in route_ids:
            payload = json.dumps({"requestId": str(uuid.uuid4()), "ref": f"routes:{rid}"})
            sio.emit("subscribe", payload)
        logger.info("Subscribed to %d route(s): %s", len(route_ids), ", ".join(route_ids))

    @sio.event
    def connect_error(data):
        logger.error("Socket.IO connect error: %s", data)

    @sio.event
    def disconnect():
        logger.info("Disconnected from live socket")

    @sio.on("message")
    def on_message(data):
        record = {
            "received_at_utc": datetime.now(timezone.utc).isoformat(),
            "data": data,
        }
        events.append(record)
        try:
            with raw_jsonl.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")
        except OSError as exc:
            logger.error("Failed to append raw JSONL message: %s", exc)

    try:
        sio.connect(base_url, socketio_path=socketio_path, transports=["websocket", "polling"])
        sio.sleep(duration_s)
    except Exception as exc:
        logger.error("Live streaming error: %s", exc)
    finally:
        if sio.connected:
            sio.disconnect()

    logger.info("Captured %d raw messages -> %s", len(events), raw_jsonl)
    if events:
        df, report = parse_events(events)
        logger.info("Validation report: %s", json.dumps(report))
        paths = save_partitioned_parquet(df, run_tag=run_tag)
        for p in paths:
            logger.info("Saved normalized Parquet -> %s", p)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stream live BMTC vehicle telemetry via Socket.IO.")
    parser.add_argument("--routes", nargs="+", default=["WflFF29b"], help="BMTC route_id values to subscribe to")
    parser.add_argument("--duration", type=int, default=30, help="Collection duration in seconds")
    args = parser.parse_args()
    stream_routes(args.routes, duration_s=args.duration)
