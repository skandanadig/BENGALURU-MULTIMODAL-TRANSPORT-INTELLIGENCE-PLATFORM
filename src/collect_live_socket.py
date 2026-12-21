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


def stream_routes(
    route_ids: list[str],
    duration_s: int = 30,
    test_drop_after_s: int = 0,
) -> dict:
    import socketio  # type: ignore

    cfg = get_socket_config()
    conn = cfg.get("connection", {})
    base_url = conn["baseUrl"]
    socketio_path = conn["path"].lstrip("/")

    run_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    raw_jsonl = RAW_DIR / f"live_raw_{run_tag}.jsonl"

    events: list[dict] = []
    state = {
        "connections": 0,
        "reconnects": 0,
        "disconnects": 0,
        "resubscribed_routes": [],
        "failed_subscriptions": [],
        "messages_before_drop": 0,
        "messages_after_reconnect": 0,
        "reconnected_once": False,
    }
    sio = socketio.Client(reconnection=True, reconnection_attempts=5, reconnection_delay=2)

    @sio.event
    def connect():
        state["connections"] += 1
        is_reconnect = state["connections"] > 1
        if is_reconnect:
            state["reconnects"] += 1
            state["reconnected_once"] = True
            logger.info(
                "EVENT=reconnect_success sid=%s reconnect_count=%d",
                sio.sid,
                state["reconnects"],
            )
        else:
            logger.info(
                "EVENT=connect_established base_url=%s path=%s sid=%s",
                base_url,
                socketio_path,
                sio.sid,
            )

        resub_ok = []
        resub_fail = []
        for rid in route_ids:
            try:
                payload = json.dumps({"requestId": str(uuid.uuid4()), "ref": f"routes:{rid}"})
                sio.emit("subscribe", payload)
                resub_ok.append(rid)
                logger.info("EVENT=subscribe_ok route_id=%s is_reconnect=%s", rid, is_reconnect)
            except Exception as exc:
                resub_fail.append({"route_id": rid, "error": str(exc)})
                logger.error("EVENT=subscribe_fail route_id=%s error=%s", rid, exc)

        if is_reconnect:
            state["resubscribed_routes"] = resub_ok
            state["failed_subscriptions"].extend(resub_fail)

    @sio.event
    def connect_error(data):
        logger.error("EVENT=connect_error detail=%s", data)

    @sio.event
    def disconnect():
        state["disconnects"] += 1
        logger.info("EVENT=connection_lost disconnect_count=%d", state["disconnects"])

    @sio.on("message")
    def on_message(data):
        record = {
            "received_at_utc": datetime.now(timezone.utc).isoformat(),
            "data": data,
        }
        events.append(record)
        if state["reconnected_once"]:
            state["messages_after_reconnect"] += 1
        else:
            state["messages_before_drop"] += 1
        try:
            with raw_jsonl.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")
        except OSError as exc:
            logger.error("Failed to append raw JSONL message: %s", exc)

    try:
        sio.connect(base_url, socketio_path=socketio_path, transports=["websocket", "polling"])
        if test_drop_after_s > 0 and test_drop_after_s < duration_s:
            sio.sleep(test_drop_after_s)
            logger.info("EVENT=controlled_drop_trigger after_s=%d", test_drop_after_s)
            try:
                ws = getattr(sio.eio, "ws", None)
                if ws is not None:
                    ws.close()
                else:
                    sio.eio.disconnect(abort=True)
            except Exception as exc:
                logger.warning("Controlled drop warning: %s", exc)
            sio.sleep(duration_s - test_drop_after_s)
        else:
            sio.sleep(duration_s)
    except Exception as exc:
        logger.error("Live streaming error: %s", exc)
    finally:
        if sio.connected:
            sio.disconnect()

    logger.info("EVENT=lifecycle_summary %s", json.dumps(state))
    logger.info("Captured %d raw messages -> %s", len(events), raw_jsonl)
    if events:
        df, report = parse_events(events)
        logger.info("Validation report: %s", json.dumps(report))
        paths = save_partitioned_parquet(df, run_tag=run_tag)
        for p in paths:
            logger.info("Saved normalized Parquet -> %s", p)
    return state


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stream live BMTC vehicle telemetry via Socket.IO.")
    parser.add_argument("--routes", nargs="+", default=["WflFF29b"], help="BMTC route_id values to subscribe to")
    parser.add_argument("--duration", type=int, default=30, help="Collection duration in seconds")
    parser.add_argument(
        "--test-drop-after",
        type=int,
        default=0,
        help="Optional: trigger a controlled WebSocket drop after N seconds to test reconnection",
    )
    args = parser.parse_args()
    stream_routes(args.routes, duration_s=args.duration, test_drop_after_s=args.test_drop_after)
