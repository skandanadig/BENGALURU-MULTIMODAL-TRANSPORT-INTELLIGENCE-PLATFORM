"""Continuous combined BMTC live telemetry + crowding collector.

Architecture (decoupled, non-blocking):
    Socket.IO listener thread  -> appends raw JSONL + updates latest_vehicles dict
    Crowding worker thread     -> periodically batches active vNos -> POST /seat/availability
                               -> appends raw JSONL + buffers normalized observations
    On graceful shutdown       -> writes date-partitioned Parquet + validation report JSON
"""
import argparse
import json
import logging
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from collect_crowding import CROWDING_COLUMNS, fetch_crowding_batch, save_crowding_parquet
from collect_live_socket import get_socket_config
from config import PROCESSED_DIR, RAW_DIR
from live_state import LiveStateStore
from parse_live_telemetry import parse_events, parse_message, save_partitioned_parquet

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def _classify_freshness(age_s: float) -> str:
    if age_s < 0:
        return "future_skew"
    if age_s <= 60:
        return "fresh"
    if age_s <= 300:
        return "delayed"
    return "stale"


def _build_validation_report(
    *,
    run_tag: str,
    live_df: pd.DataFrame,
    live_report: dict[str, Any],
    crowding_rows: list[dict[str, Any]],
    crowding_stats: dict[str, Any],
    lifecycle: dict[str, Any],
) -> dict[str, Any]:
    freshness_counts = {"fresh": 0, "delayed": 0, "stale": 0, "future_skew": 0, "missing": 0}
    if not live_df.empty:
        recv_dt = pd.to_datetime(live_df["received_at"], utc=True, errors="coerce")
        tel_dt = pd.to_datetime(live_df["telemetry_timestamp"], utc=True, errors="coerce")
        ages = (recv_dt - tel_dt).dt.total_seconds()
        for a in ages:
            if pd.isna(a):
                freshness_counts["missing"] += 1
            else:
                freshness_counts[_classify_freshness(float(a))] += 1
        missing_route_assoc = int(live_df["subscribed_route_id"].isna().sum())
        missing_vno_live = int(live_df["vehicle_number"].isna().sum())
    else:
        missing_route_assoc = 0
        missing_vno_live = 0

    if crowding_rows:
        cdf = pd.DataFrame(crowding_rows, columns=CROWDING_COLUMNS)
        c_dups = int(cdf.duplicated(subset=["vehicle_number", "observed_at", "source"]).sum())
        c_unknown = int((cdf["crowding_status"] == "unknown").sum())
        c_missing_vno = int(cdf["vehicle_number"].isna().sum())
        c_missing_ts = int(cdf["observed_at"].isna().sum())
        c_unique_vno = int(cdf["vehicle_number"].dropna().nunique())
    else:
        c_dups = c_unknown = c_missing_vno = c_missing_ts = c_unique_vno = 0

    return {
        "run_tag": run_tag,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "socket_lifecycle": lifecycle,
        "live_telemetry": {
            **live_report,
            "missing_vehicle_numbers": missing_vno_live,
            "missing_route_associations": missing_route_assoc,
            "freshness_counts": freshness_counts,
            "freshness_thresholds_s": {"fresh": "0-60", "delayed": "60-300", "stale": ">300"},
        },
        "crowding": {
            "total_observations": len(crowding_rows),
            "unique_vehicles": c_unique_vno,
            "unknown_statuses": c_unknown,
            "duplicate_observations": c_dups,
            "missing_vehicle_numbers": c_missing_vno,
            "missing_timestamps": c_missing_ts,
            **crowding_stats,
        },
    }


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    tmp.replace(path)


def _atomic_save_parquet_partitions(
    df: pd.DataFrame,
    out_root: Path,
    date_col: str,
    prefix: str,
    run_tag: str,
) -> list[Path]:
    """Atomically write date-partitioned Parquet via temp file + rename."""
    if df.empty:
        return []
    dates = pd.to_datetime(df[date_col], utc=True, errors="coerce").dt.strftime("%Y-%m-%d").fillna("unknown")
    written: list[Path] = []
    for date_str, group in df.groupby(dates):
        part_dir = out_root / f"date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        out_path = part_dir / f"{prefix}_{run_tag}.parquet"
        tmp_path = out_path.with_suffix(".parquet.tmp")
        group.to_parquet(tmp_path, index=False)
        tmp_path.replace(out_path)
        written.append(out_path)
    return written


def run_combined(
    route_ids: list[str],
    *,
    duration_s: int = 120,
    poll_interval_s: int = 30,
    min_vehicle_interval_s: int = 60,
    checkpoint_interval_s: int = 300,
    batch_size: int = 50,
    test_drop_after_s: int = 0,
    crowding_endpoint: Optional[str] = None,
) -> dict[str, Any]:
    import socketio  # type: ignore

    cfg = get_socket_config()
    conn = cfg.get("connection", {})
    base_url = conn["baseUrl"]
    socketio_path = conn["path"].lstrip("/")

    run_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    live_raw_jsonl = RAW_DIR / "live" / f"live_raw_{run_tag}.jsonl"
    crowding_raw_jsonl = RAW_DIR / "crowding" / f"crowding_raw_{run_tag}.jsonl"
    live_raw_jsonl.parent.mkdir(parents=True, exist_ok=True)
    crowding_raw_jsonl.parent.mkdir(parents=True, exist_ok=True)

    stop_event = threading.Event()
    state_lock = threading.Lock()
    latest_vehicles: dict[str, float] = {}   # vNo -> last epoch seen in live stream
    last_queried: dict[str, float] = {}      # vNo -> last epoch queried on crowding API
    live_events: list[dict[str, Any]] = []
    crowding_rows: list[dict[str, Any]] = []
    crowding_stats = {
        "batches_sent": 0,
        "batches_failed": 0,
        "total_retries": 0,
        "vehicles_with_no_response": 0,
    }
    lifecycle = {
        "connections": 0,
        "reconnects": 0,
        "disconnects": 0,
        "resubscribed_routes": [],
        "failed_subscriptions": [],
        "messages_before_drop": 0,
        "messages_after_reconnect": 0,
        "reconnected_once": False,
        "subscribed_route_count": len(route_ids),
        "checkpoints_written": 0,
        "last_successful_checkpoint": None,
        "last_telemetry_timestamp": None,
        "last_crowding_response_timestamp": None,
    }

    report_path = PROCESSED_DIR / f"validation_report_{run_tag}.json"
    live_store = LiveStateStore()
    live_store.meta["run_tag"] = run_tag
    live_store.meta["collector_started_at"] = datetime.now(timezone.utc).isoformat()
    live_store.meta["subscribed_route_count"] = len(route_ids)

    def _flush_checkpoint(label: str = "checkpoint") -> tuple[list[Path], list[Path], dict[str, Any]]:
        with state_lock:
            events_snap = list(live_events)
            crowding_snap = list(crowding_rows)
            c_stats_snap = dict(crowding_stats)
            lc_snap = dict(lifecycle)

        live_df, live_report = parse_events(events_snap)
        live_paths = _atomic_save_parquet_partitions(
            live_df, PROCESSED_DIR / "live_positions", "received_at", "live_positions", run_tag
        )
        c_df = (
            pd.DataFrame(crowding_snap, columns=CROWDING_COLUMNS)
            .drop_duplicates(subset=["vehicle_number", "observed_at", "source"], keep="first")
            .reset_index(drop=True)
            if crowding_snap
            else pd.DataFrame(columns=CROWDING_COLUMNS)
        )
        crowd_paths = _atomic_save_parquet_partitions(
            c_df, PROCESSED_DIR / "crowding_observations", "observed_at", "crowding_observations", run_tag
        )

        now_iso = datetime.now(timezone.utc).isoformat()
        with state_lock:
            lifecycle["checkpoints_written"] += 1
            lifecycle["last_successful_checkpoint"] = now_iso
            lc_snap["checkpoints_written"] = lifecycle["checkpoints_written"]
            lc_snap["last_successful_checkpoint"] = now_iso

        rep = _build_validation_report(
            run_tag=run_tag,
            live_df=live_df,
            live_report=live_report,
            crowding_rows=crowding_snap,
            crowding_stats=c_stats_snap,
            lifecycle=lc_snap,
        )
        _atomic_write_json(report_path, rep)
        logger.info(
            "EVENT=%s run_tag=%s live_rows=%d crowding_rows=%d checkpoints=%d",
            label,
            run_tag,
            len(live_df),
            len(c_df),
            lc_snap["checkpoints_written"],
        )
        return live_paths, crowd_paths, rep

    def _signal_handler(signum, frame):
        logger.info("Received signal %s, initiating graceful shutdown...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    def crowding_worker():
        logger.info(
            "Crowding worker started (poll_interval=%ds, min_vehicle_interval=%ds, batch_size=%d)",
            poll_interval_s,
            min_vehicle_interval_s,
            batch_size,
        )
        while not stop_event.is_set():
            # Wait poll_interval_s in small increments so shutdown is responsive
            if stop_event.wait(timeout=poll_interval_s):
                break
            now = time.time()
            with state_lock:
                # Active = seen in last 5 minutes and not queried recently
                candidates = [
                    vno
                    for vno, seen_ts in latest_vehicles.items()
                    if (now - seen_ts) <= 300 and (now - last_queried.get(vno, 0.0)) >= min_vehicle_interval_s
                ]
                for vno in candidates:
                    last_queried[vno] = now

            if not candidates:
                logger.info("Crowding poll: 0 eligible vehicles")
                continue

            for i in range(0, len(candidates), batch_size):
                if stop_event.is_set():
                    break
                batch = candidates[i : i + batch_size]
                rows, stats = fetch_crowding_batch(
                    batch,
                    raw_jsonl_path=crowding_raw_jsonl,
                    endpoint_url=crowding_endpoint,
                )
                with state_lock:
                    crowding_stats["batches_sent"] += 1
                    if not stats["success"]:
                        crowding_stats["batches_failed"] += 1
                    crowding_stats["total_retries"] += max(0, stats["attempts"] - 1)
                    crowding_stats["vehicles_with_no_response"] += len(stats.get("missing_vehicles", []))
                    crowding_rows.extend(rows)
                    for cr in rows:
                        live_store.update_crowding(cr)
                    if rows:
                        lifecycle["last_crowding_response_timestamp"] = rows[-1].get("response_timestamp")
                    live_store.meta["api_failure_count"] = crowding_stats["batches_failed"]
                    live_store.flush(force=True)
                logger.info("Crowding poll batch: %s", json.dumps(stats))

        logger.info("Crowding worker stopped cleanly")

    sio = socketio.Client(reconnection=True, reconnection_attempts=5, reconnection_delay=2)

    @sio.event
    def connect():
        lifecycle["connections"] += 1
        is_reconnect = lifecycle["connections"] > 1
        if is_reconnect:
            lifecycle["reconnects"] += 1
            lifecycle["reconnected_once"] = True
            logger.info("EVENT=reconnect_success sid=%s reconnect_count=%d", sio.sid, lifecycle["reconnects"])
        else:
            logger.info("EVENT=connect_established sid=%s", sio.sid)

        ok, fail = [], []
        for rid in route_ids:
            try:
                sio.emit("subscribe", json.dumps({"requestId": str(uuid.uuid4()), "ref": f"routes:{rid}"}))
                ok.append(rid)
                logger.info("EVENT=subscribe_ok route_id=%s is_reconnect=%s", rid, is_reconnect)
            except Exception as exc:
                fail.append({"route_id": rid, "error": str(exc)})
                logger.error("EVENT=subscribe_fail route_id=%s error=%s", rid, exc)

        if is_reconnect:
            lifecycle["resubscribed_routes"] = ok
            lifecycle["failed_subscriptions"].extend(fail)

    @sio.event
    def disconnect():
        lifecycle["disconnects"] += 1
        logger.info("EVENT=connection_lost disconnect_count=%d", lifecycle["disconnects"])

    @sio.on("message")
    def on_message(data):
        recv_iso = datetime.now(timezone.utc).isoformat()
        record = {"received_at_utc": recv_iso, "data": data}
        with live_raw_jsonl.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")

        _, rows = parse_message(data, recv_iso)
        now = time.time()
        with state_lock:
            live_events.append(record)
            if lifecycle["reconnected_once"]:
                lifecycle["messages_after_reconnect"] += 1
            else:
                lifecycle["messages_before_drop"] += 1
            for r in rows:
                vno = r.get("vehicle_number")
                if vno:
                    latest_vehicles[vno] = now
                    live_store.update_vehicle(r)
                ts_val = r.get("telemetry_timestamp")
                if ts_val:
                    lifecycle["last_telemetry_timestamp"] = ts_val
            live_store.meta["reconnect_count"] = lifecycle["reconnects"]
            live_store.flush(force=False)

    worker = threading.Thread(target=crowding_worker, daemon=True)
    worker.start()

    start_time = time.time()
    last_ckpt = start_time
    dropped = False
    try:
        sio.connect(base_url, socketio_path=socketio_path, transports=["websocket", "polling"])
        while not stop_event.is_set():
            now_t = time.time()
            elapsed = now_t - start_time
            if duration_s > 0 and elapsed >= duration_s:
                break
            if checkpoint_interval_s > 0 and (now_t - last_ckpt) >= checkpoint_interval_s:
                last_ckpt = now_t
                _flush_checkpoint("periodic_checkpoint")
            if test_drop_after_s > 0 and not dropped and elapsed >= test_drop_after_s:
                dropped = True
                logger.info("EVENT=controlled_drop_trigger after_s=%.1f", elapsed)
                try:
                    ws = getattr(sio.eio, "ws", None)
                    if ws is not None:
                        ws.close()
                    else:
                        sio.eio.disconnect(abort=True)
                except Exception as exc:
                    logger.warning("Controlled drop warning: %s", exc)
            time.sleep(0.5)
    finally:
        stop_event.set()
        if sio.connected:
            sio.disconnect()
        worker.join(timeout=20)

    # Final atomic flush on graceful shutdown
    live_store.flush(force=True)
    live_paths, crowd_paths, report = _flush_checkpoint("final_flush")

    logger.info("Raw live JSONL      -> %s (%d msgs)", live_raw_jsonl, len(live_events))
    logger.info("Raw crowding JSONL  -> %s", crowding_raw_jsonl)
    for p in live_paths:
        logger.info("Live Parquet        -> %s", p)
    for p in crowd_paths:
        logger.info("Crowding Parquet    -> %s", p)
    logger.info("Validation report   -> %s", report_path)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Continuous BMTC live telemetry + crowding collector.")
    parser.add_argument(
        "--routes",
        nargs="+",
        default=["WflFF29b", "grfO68xv", "zgEhXER9", "9LafiQjd", "O8oSF0Jc", "5TOdeIPI", "ksAQXR3Z", "rbNeosYb"],
    )
    parser.add_argument("--duration", type=int, default=120, help="Seconds to run (0 = continuous until Ctrl+C)")
    parser.add_argument("--poll-interval", type=int, default=30, help="Seconds between crowding poll cycles")
    parser.add_argument("--min-vehicle-interval", type=int, default=60, help="Min seconds before re-querying a vehicle")
    parser.add_argument("--checkpoint-interval", type=int, default=300, help="Seconds between periodic Parquet checkpoints")
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--test-drop-after", type=int, default=0, help="Optional controlled WebSocket drop test")
    args = parser.parse_args()
    run_combined(
        args.routes,
        duration_s=args.duration,
        poll_interval_s=args.poll_interval,
        min_vehicle_interval_s=args.min_vehicle_interval,
        checkpoint_interval_s=args.checkpoint_interval,
        batch_size=args.batch_size,
        test_drop_after_s=args.test_drop_after,
    )

