"""Phase 5 Stage 2: Core multimodal Bengaluru journey routing engine.

Combines:
- Complete static BMTC network (routes.parquet, stops.parquet, route_stops.parquet)
- Static Namma Metro network (metro_stations.parquet, metro_line_stations.parquet, metro_interchanges.parquet)
- Official BMRCL timetable schedule engine (src/metro_schedule_engine.py)
- Estimated straight-line Haversine BMTC <-> Metro walk transfers (<= 500 m)

Pure Python stdlib (`heapq`) + pandas. Zero new dependencies.
All durations and walk transfers are clearly labelled estimates/approximations.
"""
import heapq
import json
import math
import re
import time
from datetime import datetime
from typing import Any, Optional

import pandas as pd

from config import DATA_DIR, PROCESSED_DIR
from metro_schedule_engine import get_line_schedule, to_ist

DEFAULT_CONFIG = {
    "bmtc_avg_speed_kmh": 18.0,
    "metro_interstation_s": 135.0,
    "metro_interchange_s": 240.0,
    "walk_speed_mps": 1.2,
    "walk_detour_factor": 1.3,
    "max_walk_distance_m": 500.0,
    "transfer_penalty_s": 300.0,
}


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def _parse_headway_s(freq_raw: Optional[str]) -> Optional[float]:
    if not freq_raw or not isinstance(freq_raw, str):
        return None
    m = re.search(r"(\d+(?:\.\d+)?)", freq_raw)
    return float(m.group(1)) * 60.0 if m else None


class MultimodalGraph:
    def __init__(self, config: Optional[dict[str, Any]] = None):
        self.config = {**DEFAULT_CONFIG, **(config or {})}
        self.nodes: dict[tuple[str, str], dict[str, Any]] = {}
        self.adj: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.monitored_bmtc_routes: set[str] = set()
        self.stats: dict[str, Any] = {}

    def _add_edge(self, src: tuple[str, str], edge: dict[str, Any]) -> None:
        self.adj.setdefault(src, []).append(edge)

    def build(self) -> "MultimodalGraph":
        t0 = time.perf_counter()
        cfg = self.config
        bus_mps = (cfg["bmtc_avg_speed_kmh"] * 1000.0) / 3600.0

        # Load monitored 40 BMTC routes
        p40 = DATA_DIR / "config" / "pilot_40_routes.json"
        if p40.exists():
            self.monitored_bmtc_routes = set(json.loads(p40.read_text(encoding="utf-8")).get("routes", []))

        # 1. BMTC nodes
        b_stops = pd.read_parquet(PROCESSED_DIR / "stops.parquet", columns=["stop_id", "stop_name", "stop_lat", "stop_lon"])
        for row in b_stops.itertuples(index=False):
            if pd.isna(row.stop_lat) or pd.isna(row.stop_lon):
                continue
            nid = ("BMTC", str(row.stop_id))
            self.nodes[nid] = {
                "mode": "BMTC",
                "id": str(row.stop_id),
                "name": str(row.stop_name),
                "lat": float(row.stop_lat),
                "lon": float(row.stop_lon),
            }

        # 2. BMTC directed ride edges (full static network)
        r_meta = pd.read_parquet(PROCESSED_DIR / "routes.parquet", columns=["route_id", "route_name", "direction"])
        route_names = dict(zip(r_meta["route_id"].astype(str), r_meta["route_name"].astype(str)))
        route_dirs = dict(zip(r_meta["route_id"].astype(str), r_meta["direction"].astype(str)))

        rs = pd.read_parquet(
            PROCESSED_DIR / "route_stops.parquet",
            columns=["route_id", "stop_sequence", "stop_id"],
        ).sort_values(["route_id", "stop_sequence"])

        bmtc_edges = 0
        prev_rid = None
        prev_nid = None
        for row in rs.itertuples(index=False):
            rid = str(row.route_id)
            nid = ("BMTC", str(row.stop_id))
            if rid == prev_rid and prev_nid is not None and prev_nid != nid:
                if prev_nid in self.nodes and nid in self.nodes:
                    p1, p2 = self.nodes[prev_nid], self.nodes[nid]
                    dist_m = haversine_m(p1["lat"], p1["lon"], p2["lat"], p2["lon"])
                    dur_s = max(15.0, (dist_m * 1.15) / bus_mps)
                    self._add_edge(prev_nid, {
                        "to": nid,
                        "kind": "BUS",
                        "service_key": f"BUS:{rid}",
                        "route_id": rid,
                        "route_name": route_names.get(rid, rid),
                        "direction": route_dirs.get(rid, "UP"),
                        "distance_m": round(dist_m, 1),
                        "duration_s": round(dur_s, 1),
                        "monitored": rid in self.monitored_bmtc_routes,
                    })
                    bmtc_edges += 1
            prev_rid = rid
            prev_nid = nid

        # 3. Metro nodes
        m_dir = PROCESSED_DIR / "metro"
        m_stops = pd.read_parquet(m_dir / "metro_stations.parquet", columns=["stop_id", "stop_name", "stop_lat", "stop_lon"])
        metro_nodes_list = []
        for row in m_stops.itertuples(index=False):
            nid = ("METRO", str(row.stop_id))
            info = {
                "mode": "METRO",
                "id": str(row.stop_id),
                "name": str(row.stop_name),
                "lat": float(row.stop_lat),
                "lon": float(row.stop_lon),
            }
            self.nodes[nid] = info
            metro_nodes_list.append((nid, info))

        # 4. Metro direction-aware ride edges
        m_ls = pd.read_parquet(
            m_dir / "metro_line_stations.parquet",
            columns=["route_id", "direction_id", "station_sequence", "station_id"],
        ).sort_values(["route_id", "direction_id", "station_sequence"])

        metro_edges = 0
        for (lid, did), grp in m_ls.groupby(["route_id", "direction_id"]):
            st_ids = [str(x) for x in grp["station_id"].tolist()]
            for i in range(len(st_ids) - 1):
                u = ("METRO", st_ids[i])
                v = ("METRO", st_ids[i + 1])
                if u in self.nodes and v in self.nodes and u != v:
                    dist_m = haversine_m(self.nodes[u]["lat"], self.nodes[u]["lon"], self.nodes[v]["lat"], self.nodes[v]["lon"])
                    self._add_edge(u, {
                        "to": v,
                        "kind": "METRO",
                        "service_key": f"METRO:{lid}:{did}",
                        "line_id": str(lid),
                        "direction": str(did),
                        "distance_m": round(dist_m, 1),
                        "duration_s": cfg["metro_interstation_s"],
                    })
                    metro_edges += 1

        # 5. BMTC <-> Metro estimated walk-transfer edges
        max_w = cfg["max_walk_distance_m"]
        detour = cfg["walk_detour_factor"]
        w_speed = cfg["walk_speed_mps"]
        b_nodes_list = [(nid, info) for nid, info in self.nodes.items() if nid[0] == "BMTC"]

        walk_edges = 0
        for m_nid, m_info in metro_nodes_list:
            mlat, mlon = m_info["lat"], m_info["lon"]
            for b_nid, b_info in b_nodes_list:
                if abs(mlat - b_info["lat"]) > 0.006 or abs(mlon - b_info["lon"]) > 0.006:
                    continue
                d_straight = haversine_m(mlat, mlon, b_info["lat"], b_info["lon"])
                if d_straight <= max_w:
                    d_est = round(d_straight * detour, 1)
                    dur_s = round(d_est / w_speed, 1)
                    edge_meta = {
                        "kind": "WALK",
                        "service_key": "WALK",
                        "straight_line_m": round(d_straight, 1),
                        "distance_m": d_est,
                        "duration_s": dur_s,
                        "transfer_type": "estimated_walk_transfer",
                    }
                    self._add_edge(m_nid, {"to": b_nid, **edge_meta})
                    self._add_edge(b_nid, {"to": m_nid, **edge_meta})
                    walk_edges += 2

        build_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        self.stats = {
            "bmtc_nodes": len(b_nodes_list),
            "metro_nodes": len(metro_nodes_list),
            "total_nodes": len(self.nodes),
            "bmtc_edges": bmtc_edges,
            "metro_edges": metro_edges,
            "walk_edges": walk_edges,
            "total_edges": bmtc_edges + metro_edges + walk_edges,
            "build_time_ms": build_ms,
        }
        return self

    def _metro_wait_and_status(self, line_id: str, dt_ist: datetime) -> tuple[bool, float, str]:
        if line_id == "PINK":
            return False, 0.0, "unavailable"
        sched = get_line_schedule(line_id, at_dt=dt_ist)
        if sched["operating_status"] != "in_published_service":
            return False, 0.0, sched["operating_status"]
        bands = sched.get("active_frequency_bands") or sched.get("active_peak_bands") or []
        headways = [h for h in (_parse_headway_s(b.get("frequency_raw")) for b in bands) if h]
        wait_s = (min(headways) / 2.0) if headways else 0.0
        return True, round(wait_s, 1), "in_published_service"

    def find_path(
        self,
        origin: tuple[str, str],
        dest: tuple[str, str],
        *,
        at_dt: Optional[datetime] = None,
        allowed_modes: Optional[set[str]] = None,
        transfer_penalty_s: Optional[float] = None,
    ) -> Optional[dict[str, Any]]:
        if origin not in self.nodes or dest not in self.nodes:
            return None
        if origin == dest:
            return {
                "origin": self.nodes[origin],
                "destination": self.nodes[dest],
                "total_duration_s": 0.0,
                "in_vehicle_duration_s": 0.0,
                "walking_duration_s": 0.0,
                "expected_wait_s": 0.0,
                "transfer_penalty_s": 0.0,
                "transfers": 0,
                "total_walk_distance_m": 0.0,
                "legs": [],
            }

        dt_ist = to_ist(at_dt)
        t_pen = self.config["transfer_penalty_s"] if transfer_penalty_s is None else transfer_penalty_s
        modes = allowed_modes or {"BUS", "METRO", "WALK"}

        # Cache Metro line availability/wait for this query timestamp
        metro_cache: dict[str, tuple[bool, float, str]] = {}
        for lid in ("PURPLE", "GREEN", "YELLOW", "PINK"):
            metro_cache[lid] = self._metro_wait_and_status(lid, dt_ist)

        # State: (node, current_service_key)
        dest_info = self.nodes[dest]
        d_lat, d_lon = dest_info["lat"], dest_info["lon"]
        # Admissible max speed (~54 km/h) for A* heuristic so shortest-path optimality is preserved
        max_mps = 15.0

        def _heuristic(nid: tuple[str, str]) -> float:
            info = self.nodes[nid]
            return haversine_m(info["lat"], info["lon"], d_lat, d_lon) / max_mps

        start_state = (origin, None)
        heap: list[tuple[float, float, tuple[tuple[str, str], Optional[str]]]] = [(_heuristic(origin), 0.0, start_state)]
        dist: dict[tuple[tuple[str, str], Optional[str]], float] = {start_state: 0.0}
        prev: dict[tuple[tuple[str, str], Optional[str]], tuple[tuple[tuple[str, str], Optional[str]], dict[str, Any]]] = {}

        best_end = None
        best_cost = float("inf")

        while heap:
            _f, cost, state = heapq.heappop(heap)
            if cost > dist.get(state, float("inf")):
                continue
            node, cur_sk = state
            if node == dest:
                best_end = state
                best_cost = cost
                break

            for edge in self.adj.get(node, []):
                ekind = edge["kind"]
                if ekind not in modes:
                    continue
                nxt_sk = edge["service_key"]
                wait_s = 0.0
                pen = 0.0

                if ekind == "METRO":
                    lid = edge["line_id"]
                    ok, est_wait, _ = metro_cache.get(lid, (False, 0.0, "unavailable"))
                    if not ok:
                        continue
                    if cur_sk != nxt_sk:
                        wait_s = est_wait
                        if cur_sk is not None and cur_sk != "WALK":
                            pen = t_pen
                elif ekind == "BUS":
                    if cur_sk != nxt_sk and cur_sk is not None and cur_sk != "WALK":
                        pen = t_pen

                step_cost = edge["duration_s"] + wait_s + pen
                nxt_node = edge["to"]
                nxt_state = (nxt_node, nxt_sk)
                new_cost = cost + step_cost
                if new_cost < dist.get(nxt_state, float("inf")):
                    dist[nxt_state] = new_cost
                    prev[nxt_state] = (state, {**edge, "from": node, "wait_s": wait_s, "penalty_s": pen})
                    heapq.heappush(heap, (new_cost + _heuristic(nxt_node), new_cost, nxt_state))

        if best_end is None:
            return None

        # Reconstruct edge sequence
        edges = []
        s = best_end
        while s in prev:
            ps, e = prev[s]
            edges.append(e)
            s = ps
        edges.reverse()

        # Collapse consecutive edges with same service_key into legs
        legs: list[dict[str, Any]] = []
        for e in edges:
            if legs and legs[-1]["service_key"] == e["service_key"]:
                leg = legs[-1]
                leg["to_id"] = e["to"][1]
                leg["to_name"] = self.nodes[e["to"]]["name"]
                leg["distance_m"] = round(leg["distance_m"] + e["distance_m"], 1)
                leg["duration_s"] = round(leg["duration_s"] + e["duration_s"], 1)
                leg["stop_count"] += 1
            else:
                leg = {
                    "kind": e["kind"],
                    "service_key": e["service_key"],
                    "from_id": e["from"][1],
                    "from_name": self.nodes[e["from"]]["name"],
                    "to_id": e["to"][1],
                    "to_name": self.nodes[e["to"]]["name"],
                    "distance_m": e["distance_m"],
                    "duration_s": e["duration_s"],
                    "expected_wait_s": e["wait_s"],
                    "stop_count": 1,
                }
                if e["kind"] == "BUS":
                    leg["route_id"] = e["route_id"]
                    leg["route_name"] = e["route_name"]
                    leg["direction"] = e["direction"]
                    leg["monitored"] = e["monitored"]
                elif e["kind"] == "METRO":
                    leg["line_id"] = e["line_id"]
                    leg["direction"] = e["direction"]
                elif e["kind"] == "WALK":
                    leg["straight_line_m"] = e["straight_line_m"]
                    leg["transfer_type"] = "estimated_walk_transfer"
                legs.append(leg)

        in_veh = sum(l["duration_s"] for l in legs if l["kind"] in ("BUS", "METRO"))
        walk_s = sum(l["duration_s"] for l in legs if l["kind"] == "WALK")
        walk_m = sum(l["distance_m"] for l in legs if l["kind"] == "WALK")
        wait_s = sum(l["expected_wait_s"] for l in legs)
        transit_legs = [l for l in legs if l["kind"] in ("BUS", "METRO")]
        transfers = max(0, len(transit_legs) - 1)
        tot_pen = round(best_cost - (in_veh + walk_s + wait_s), 1)

        return {
            "origin": self.nodes[origin],
            "destination": self.nodes[dest],
            "total_duration_s": round(in_veh + walk_s + wait_s, 1),
            "in_vehicle_duration_s": round(in_veh, 1),
            "walking_duration_s": round(walk_s, 1),
            "expected_wait_s": round(wait_s, 1),
            "transfer_penalty_s": max(0.0, tot_pen),
            "transfers": transfers,
            "total_walk_distance_m": round(walk_m, 1),
            "legs": legs,
            "disclosure": "Estimated durations based on static networks & published frequency bands (no live bus ETAs).",
        }

    def plan_journeys(
        self,
        origin: tuple[str, str],
        dest: tuple[str, str],
        *,
        at_dt: Optional[datetime] = None,
    ) -> list[dict[str, Any]]:
        """Return up to 3 distinct journey alternatives (fastest, fewest transfers, bus-only)."""
        candidates: list[dict[str, Any]] = []
        seen_sigs: set[tuple[str, ...]] = set()

        configs = [
            ("fastest", {"BUS", "METRO", "WALK"}, self.config["transfer_penalty_s"]),
            ("fewest_transfers", {"BUS", "METRO", "WALK"}, self.config["transfer_penalty_s"] * 4.0),
            ("bus_only", {"BUS"}, self.config["transfer_penalty_s"]),
        ]
        for label, modes, pen in configs:
            j = self.find_path(origin, dest, at_dt=at_dt, allowed_modes=modes, transfer_penalty_s=pen)
            if j is None:
                continue
            sig = tuple(l["service_key"] for l in j["legs"])
            if sig in seen_sigs:
                continue
            seen_sigs.add(sig)
            j["strategy"] = label
            candidates.append(j)

        return candidates

