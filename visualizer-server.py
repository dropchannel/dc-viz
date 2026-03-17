"""
visualizer_server.py — DropChannel Topology Visualizer Server

Watches a telemetry directory, reconstructs topology by joining
participant telemetry blobs, and streams live state to a browser
via Server-Sent Events (SSE).

Usage:
  pip install fastapi uvicorn watchdog
  python visualizer_server.py [--telemetry-dir ./telemetry] [--port 7700]

Then open: http://localhost:7700
"""

import argparse
import asyncio
import json
import threading
import time
from datetime import datetime
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, StreamingResponse

# ---------------------------------------------------------------------------
# State store
# ---------------------------------------------------------------------------


class TelemetryStore:
    """Thread-safe store for participant telemetry blobs."""

    def __init__(self):
        self._lock = threading.Lock()
        self._participants: dict[str, dict] = {}
        self._last_modified: dict[str, float] = {}

    def update(self, participant_id: str, blob: dict):
        with self._lock:
            self._participants[participant_id] = blob
            self._last_modified[participant_id] = time.time()

    def remove(self, participant_id: str):
        with self._lock:
            self._participants.pop(participant_id, None)
            self._last_modified.pop(participant_id, None)

    def snapshot(self) -> dict[str, dict]:
        with self._lock:
            return dict(self._participants)


store = TelemetryStore()


# ---------------------------------------------------------------------------
# Topology reconstruction
# ---------------------------------------------------------------------------


def reconstruct_topology(participants: dict[str, dict]) -> dict:
    """
    Given a flat map of participant blobs, reconstruct:
      - nodes: list of participant descriptors with display metadata
      - edges: list of {source, target, channel_id} directed connections
      - pipelines: list of {pipeline_id, ordered participant_ids}

    Edge reconstruction rule:
      participant[i].send_channel_id == participant[j].recv_channel_id → edge i→j
    """
    now = time.time()

    nodes = []
    for pid, blob in participants.items():
        staleness_s = (
            now
            - datetime.fromisoformat(
                blob.get("last_updated", "1970-01-01T00:00:00.000Z").replace("Z", "+00:00")
            ).timestamp()
        )
        nodes.append(
            {
                "id": pid,
                "role": blob.get("role", "unknown"),
                "pipeline": blob.get("pipeline", "unknown"),
                "state": blob.get("state", "unknown"),
                "recv_channel_id": blob.get("recv_channel_id"),
                "send_channel_id": blob.get("send_channel_id"),
                "recv_occupied": blob.get("recv_occupied", False),
                "send_occupied": blob.get("send_occupied", False),
                "poll_interval_ms": blob.get("poll_interval_ms", 1000),
                "last_updated": blob.get("last_updated"),
                "stale": staleness_s > 5.0,
                "staleness_s": round(staleness_s, 1),
            }
        )

    # Build channel_id → participant_id lookup for recv and send sides
    recv_map: dict[str, str] = {}  # channel_id → participant who receives on it
    send_map: dict[str, str] = {}  # channel_id → participant who sends on it

    for node in nodes:
        if node["recv_channel_id"]:
            recv_map[node["recv_channel_id"]] = node["id"]
        if node["send_channel_id"]:
            send_map[node["send_channel_id"]] = node["id"]

    # Edges: for each sender, find who receives on same channel
    edges = []
    for node in nodes:
        ch = node["send_channel_id"]
        if ch and ch in recv_map:
            target = recv_map[ch]
            edges.append(
                {
                    "source": node["id"],
                    "target": target,
                    "channel_id": ch,
                    "occupied": node["send_occupied"],
                }
            )

    # Group into pipelines and order participants
    pipeline_map: dict[str, list] = {}
    for node in nodes:
        pl = node["pipeline"]
        pipeline_map.setdefault(pl, []).append(node["id"])

    # Order each pipeline by following send→recv chain
    pipelines = []
    for pl_id, pids in pipeline_map.items():
        ordered = _order_pipeline(pids, nodes, edges)
        pipelines.append({"pipeline_id": pl_id, "participants": ordered})

    return {"nodes": nodes, "edges": edges, "pipelines": pipelines}


def _order_pipeline(pids: list[str], nodes: list[dict], edges: list[dict]) -> list[str]:
    """Order participants in a pipeline by following the edge chain."""
    pid_set = set(pids)
    # Find edge map within this pipeline
    targets_of: dict[str, str] = {}
    sources_of: dict[str, str] = {}
    for e in edges:
        if e["source"] in pid_set and e["target"] in pid_set:
            targets_of[e["source"]] = e["target"]
            sources_of[e["target"]] = e["source"]

    # Find the head: participant with no incoming edge within pipeline
    heads = [p for p in pids if p not in sources_of]
    if not heads:
        return pids  # cycle or unknown — return as-is

    ordered = []
    current = heads[0]
    visited = set()
    while current and current not in visited:
        ordered.append(current)
        visited.add(current)
        current = targets_of.get(current)

    # Add any unlinked stragglers
    for p in pids:
        if p not in visited:
            ordered.append(p)

    return ordered


# ---------------------------------------------------------------------------
# Directory watcher
# ---------------------------------------------------------------------------


def watch_telemetry_dir(telemetry_dir: Path):
    """Poll the telemetry directory for JSON file changes."""
    known_mtimes: dict[str, float] = {}

    while True:
        try:
            current_files = {f.stem: f for f in telemetry_dir.glob("*.json")}

            # Detect new or modified files
            for pid, fpath in current_files.items():
                mtime = fpath.stat().st_mtime
                if known_mtimes.get(pid) != mtime:
                    try:
                        blob = json.loads(fpath.read_text())
                        store.update(pid, blob)
                        known_mtimes[pid] = mtime
                    except json.JSONDecodeError, OSError:
                        pass  # mid-write race, skip

            # Detect removed files
            for pid in list(known_mtimes.keys()):
                if pid not in current_files:
                    store.remove(pid)
                    del known_mtimes[pid]

        except Exception as e:
            print(f"[watcher] error: {e}")

        time.sleep(0.2)


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

app = FastAPI(title="DropChannel Visualizer")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

HTML_PATH = Path(__file__).parent / "visualizer.html"


@app.get("/", response_class=HTMLResponse)
async def root():
    if HTML_PATH.exists():
        return HTMLResponse(HTML_PATH.read_text())
    return HTMLResponse("<h1>visualizer.html not found</h1>")


@app.get("/api/topology")
async def topology():
    snap = store.snapshot()
    return reconstruct_topology(snap)


@app.get("/api/stream")
async def stream(request: Request):
    """SSE endpoint — pushes topology snapshots whenever state changes."""

    async def event_generator():
        last_hash = None
        while True:
            if await request.is_disconnected():
                break

            snap = store.snapshot()
            topo = reconstruct_topology(snap)
            payload = json.dumps(topo)
            h = hash(payload)

            if h != last_hash:
                last_hash = h
                yield f"data: {payload}\n\n"

            await asyncio.sleep(0.25)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description="DropChannel topology visualizer")
    parser.add_argument(
        "--telemetry-dir", default="./telemetry", help="Telemetry directory to watch"
    )
    parser.add_argument("--port", type=int, default=7700, help="HTTP port")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host")
    args = parser.parse_args()

    telemetry_dir = Path(args.telemetry_dir)
    telemetry_dir.mkdir(parents=True, exist_ok=True)

    # Start watcher thread
    watcher = threading.Thread(target=watch_telemetry_dir, args=(telemetry_dir,), daemon=True)
    watcher.start()

    print(f"[server] Watching: {telemetry_dir.resolve()}")
    print(f"[server] Open: http://{args.host}:{args.port}")

    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
