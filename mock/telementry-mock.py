"""
telemetry_mock.py — DropChannel Telemetry Mock Emitter

Simulates a running DropChannel system by writing telemetry JSON files
into a shared telemetry directory, with realistic state transitions.

Topology simulated (configurable at bottom):
  client-a (originator) → node-1 → node-2 → node-3 → client-b (terminator)   [pipeline: a_to_b]
  client-b (originator) → node-4 → node-5 → client-a (terminator)             [pipeline: b_to_a]

Usage:
  python telemetry_mock.py [--telemetry-dir ./telemetry] [--tick-ms 400]
"""

import json
import time
import random
import argparse
import threading
from pathlib import Path
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Telemetry blob schema
# ---------------------------------------------------------------------------
# Common fields (all participants):
#   participant_id   str   unique identifier
#   role             str   "originator" | "terminator" | "node"
#   pipeline         str   arbitrary label, e.g. "a_to_b"
#   last_updated     str   ISO-8601 UTC timestamp
#   poll_interval_ms int   nominal poll interval this participant uses
#
# Nodes additionally:
#   recv_channel_id  str   storage channel ID for incoming slot
#   send_channel_id  str   storage channel ID for outgoing slot
#   recv_occupied    bool
#   send_occupied    bool
#   state            str   "recv_polling" | "send_polling" | "error" | "offline"
#
# Originators additionally:
#   send_channel_id  str
#   send_occupied    bool
#   state            str   "idle" | "sending" | "awaiting_ack" | "offline"
#
# Terminators additionally:
#   recv_channel_id  str
#   recv_occupied    bool
#   state            str   "recv_polling" | "reading" | "offline"
# ---------------------------------------------------------------------------


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Participant:
    def __init__(self, cfg):
        self.cfg = cfg
        self.state = {}

    def emit(self, telemetry_dir: Path):
        blob = {**self.cfg, **self.state, "last_updated": now_iso()}
        path = telemetry_dir / f"{self.cfg['participant_id']}.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(blob, indent=2))
        tmp.replace(path)

    def tick(self):
        raise NotImplementedError


# ---------------------------------------------------------------------------
# Pipeline state machine — drives a chain of participants together
# ---------------------------------------------------------------------------


class Pipeline:
    """
    Manages a single unidirectional Winch pipeline.
    State machine: blob travels forward, then ACK cascades backward.
    """

    PHASE_IDLE = "idle"
    PHASE_FORWARD = "forward"  # blob propagating hop by hop
    PHASE_ACK = "ack"  # cascade propagating backward
    PHASE_COMPLETE = "complete"  # brief pause before next cycle

    def __init__(self, pipeline_id, participants, cycle_ticks=40, idle_ticks=20):
        """
        participants: ordered list [originator, node, node, ..., terminator]
        """
        self.pipeline_id = pipeline_id
        self.parts = participants  # Participant objects in order
        self.n = len(participants)
        self.cycle_ticks = cycle_ticks
        self.idle_ticks = idle_ticks
        self._phase = self.PHASE_IDLE
        self._tick = 0
        self._phase_tick = 0
        self._forward_hop = 0  # which hop has the blob right now
        self._ack_hop = 0  # which hop is being cleared
        self._offline_participant = None
        self._offline_ticks_remaining = 0
        self._stall_injected = False

        # Initialize clean state
        self._clear_all()

    def _clear_all(self):
        for i, p in enumerate(self.parts):
            role = p.cfg["role"]
            if role == "originator":
                p.state.update({"send_occupied": False, "state": "idle"})
            elif role == "terminator":
                p.state.update({"recv_occupied": False, "state": "recv_polling"})
            else:
                p.state.update(
                    {
                        "recv_occupied": False,
                        "send_occupied": False,
                        "state": "recv_polling",
                    }
                )

    def tick(self):
        self._tick += 1
        self._phase_tick += 1

        # Occasionally inject an offline participant for drama
        if (
            self._tick % 120 == 0
            and self._offline_participant is None
            and self._phase == self.PHASE_FORWARD
            and not self._stall_injected
        ):
            idx = random.randint(1, self.n - 2)  # a middle node
            self._offline_participant = idx
            self._offline_ticks_remaining = random.randint(15, 30)
            self._stall_injected = True

        if self._offline_participant is not None:
            p = self.parts[self._offline_participant]
            p.state["state"] = "offline"
            self._offline_ticks_remaining -= 1
            if self._offline_ticks_remaining <= 0:
                self._offline_participant = None
                self._stall_injected = False

        if self._phase == self.PHASE_IDLE:
            self._tick_idle()
        elif self._phase == self.PHASE_FORWARD:
            self._tick_forward()
        elif self._phase == self.PHASE_ACK:
            self._tick_ack()
        elif self._phase == self.PHASE_COMPLETE:
            self._tick_complete()

    def _tick_idle(self):
        if self._phase_tick >= self.idle_ticks:
            self._start_forward()

    def _start_forward(self):
        self._clear_all()
        self._phase = self.PHASE_FORWARD
        self._phase_tick = 0
        self._forward_hop = 0
        # Originator begins sending
        orig = self.parts[0]
        orig.state["send_occupied"] = True
        orig.state["state"] = "awaiting_ack"

    def _tick_forward(self):
        # Skip advancement if next hop is offline
        next_hop = self._forward_hop + 1
        if next_hop < self.n:
            next_p = self.parts[next_hop]
            if next_p.state.get("state") == "offline":
                return  # stall — blob sits, waiting

        # Advance blob every few ticks
        ticks_per_hop = max(2, self.cycle_ticks // (self.n * 2))
        if self._phase_tick % ticks_per_hop != 0:
            return

        hop = self._forward_hop

        if hop < self.n - 1:
            curr = self.parts[hop]
            nxt = self.parts[hop + 1]

            # Mark next participant's recv as occupied
            if nxt.cfg["role"] == "terminator":
                nxt.state["recv_occupied"] = True
                nxt.state["state"] = "reading"
            else:
                nxt.state["recv_occupied"] = True
                nxt.state["state"] = (
                    "send_polling" if nxt.state.get("send_occupied") else "recv_polling"
                )

            # Node: also fill its send slot once it has recv
            if nxt.cfg["role"] == "node":
                nxt.state["send_occupied"] = True
                nxt.state["state"] = "send_polling"

            self._forward_hop += 1

            if self._forward_hop == self.n - 1:
                # Blob reached terminator — begin ACK
                self._phase = self.PHASE_ACK
                self._phase_tick = 0
                self._ack_hop = self.n - 1

    def _tick_ack(self):
        ticks_per_hop = max(2, self.cycle_ticks // (self.n * 2))
        if self._phase_tick % ticks_per_hop != 0:
            return

        hop = self._ack_hop

        if hop > 0:
            curr = self.parts[hop]
            prev = self.parts[hop - 1]

            # Clear current participant's recv
            if curr.cfg["role"] == "terminator":
                curr.state["recv_occupied"] = False
                curr.state["state"] = "recv_polling"
            elif curr.cfg["role"] == "node":
                curr.state["recv_occupied"] = False
                curr.state["send_occupied"] = False
                curr.state["state"] = "recv_polling"

            # Clear previous participant's send
            if prev.cfg["role"] == "originator":
                prev.state["send_occupied"] = False
                prev.state["state"] = "idle"
            elif prev.cfg["role"] == "node":
                prev.state["send_occupied"] = False

            self._ack_hop -= 1

            if self._ack_hop == 0:
                self._phase = self.PHASE_COMPLETE
                self._phase_tick = 0

    def _tick_complete(self):
        if self._phase_tick >= 5:
            self._phase = self.PHASE_IDLE
            self._phase_tick = 0
            self._stall_injected = False


# ---------------------------------------------------------------------------
# Topology builder
# ---------------------------------------------------------------------------


def build_topology():
    """
    Build two pipelines:
      a_to_b: client-a → node-1 → node-2 → node-3 → client-b
      b_to_a: client-b → node-4 → node-5 → client-a
    """

    # Channel IDs — these are the "addresses" of storage slots.
    # Adjacency: participant[i].send_channel_id == participant[i+1].recv_channel_id

    participants = []

    # --- Pipeline a_to_b ---
    ca = Participant(
        {
            "participant_id": "client-a",
            "role": "originator",
            "pipeline": "a_to_b",
            "send_channel_id": "winch-atb-0-1",
            "poll_interval_ms": 500,
        }
    )
    ca.state = {"send_occupied": False, "state": "idle"}

    n1 = Participant(
        {
            "participant_id": "node-1",
            "role": "node",
            "pipeline": "a_to_b",
            "recv_channel_id": "winch-atb-0-1",
            "send_channel_id": "winch-atb-1-2",
            "poll_interval_ms": 800,
        }
    )
    n1.state = {"recv_occupied": False, "send_occupied": False, "state": "recv_polling"}

    n2 = Participant(
        {
            "participant_id": "node-2",
            "role": "node",
            "pipeline": "a_to_b",
            "recv_channel_id": "winch-atb-1-2",
            "send_channel_id": "winch-atb-2-3",
            "poll_interval_ms": 1000,
        }
    )
    n2.state = {"recv_occupied": False, "send_occupied": False, "state": "recv_polling"}

    n3 = Participant(
        {
            "participant_id": "node-3",
            "role": "node",
            "pipeline": "a_to_b",
            "recv_channel_id": "winch-atb-2-3",
            "send_channel_id": "winch-atb-3-b",
            "poll_interval_ms": 600,
        }
    )
    n3.state = {"recv_occupied": False, "send_occupied": False, "state": "recv_polling"}

    cb_term = Participant(
        {
            "participant_id": "client-b",
            "role": "terminator",
            "pipeline": "a_to_b",
            "recv_channel_id": "winch-atb-3-b",
            "poll_interval_ms": 500,
        }
    )
    cb_term.state = {"recv_occupied": False, "state": "recv_polling"}

    pipeline_atb = Pipeline(
        "a_to_b", [ca, n1, n2, n3, cb_term], cycle_ticks=50, idle_ticks=25
    )

    # --- Pipeline b_to_a ---
    cb_orig = Participant(
        {
            "participant_id": "client-b-tx",
            "role": "originator",
            "pipeline": "b_to_a",
            "send_channel_id": "winch-bta-0-1",
            "poll_interval_ms": 500,
        }
    )
    cb_orig.state = {"send_occupied": False, "state": "idle"}

    n4 = Participant(
        {
            "participant_id": "node-4",
            "role": "node",
            "pipeline": "b_to_a",
            "recv_channel_id": "winch-bta-0-1",
            "send_channel_id": "winch-bta-1-2",
            "poll_interval_ms": 900,
        }
    )
    n4.state = {"recv_occupied": False, "send_occupied": False, "state": "recv_polling"}

    n5 = Participant(
        {
            "participant_id": "node-5",
            "role": "node",
            "pipeline": "b_to_a",
            "recv_channel_id": "winch-bta-1-2",
            "send_channel_id": "winch-bta-2-a",
            "poll_interval_ms": 700,
        }
    )
    n5.state = {"recv_occupied": False, "send_occupied": False, "state": "recv_polling"}

    ca_term = Participant(
        {
            "participant_id": "client-a-rx",
            "role": "terminator",
            "pipeline": "b_to_a",
            "recv_channel_id": "winch-bta-2-a",
            "poll_interval_ms": 500,
        }
    )
    ca_term.state = {"recv_occupied": False, "state": "recv_polling"}

    pipeline_bta = Pipeline(
        "b_to_a", [cb_orig, n4, n5, ca_term], cycle_ticks=40, idle_ticks=30
    )

    all_participants = [ca, n1, n2, n3, cb_term, cb_orig, n4, n5, ca_term]
    pipelines = [pipeline_atb, pipeline_bta]

    return all_participants, pipelines


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------


def run(telemetry_dir: Path, tick_ms: int):
    telemetry_dir.mkdir(parents=True, exist_ok=True)
    all_participants, pipelines = build_topology()

    print(f"[mock] Writing telemetry to: {telemetry_dir.resolve()}")
    print(f"[mock] {len(all_participants)} participants, {len(pipelines)} pipelines")
    print(f"[mock] Tick interval: {tick_ms}ms")
    print("[mock] Running... Ctrl-C to stop.")

    while True:
        for pipeline in pipelines:
            pipeline.tick()
        for p in all_participants:
            p.emit(telemetry_dir)
        time.sleep(tick_ms / 1000.0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DropChannel telemetry mock emitter")
    parser.add_argument(
        "--telemetry-dir",
        default="./telemetry",
        help="Directory to write telemetry JSON files",
    )
    parser.add_argument(
        "--tick-ms", type=int, default=400, help="Tick interval in milliseconds"
    )
    args = parser.parse_args()

    run(Path(args.telemetry_dir), args.tick_ms)
