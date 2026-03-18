# dropchannel-viz

Local playground visualizer for DropChannel topologies.

Watches a shared telemetry directory populated by nodes/clients emitting
`{participant_id}.json` files, reconstructs the topology graph by joining
channel IDs, and renders a live web-based diagram.

## Quick start

```bash
# Install dependencies
pip install fastapi uvicorn

# Terminal 1: run the mock emitter
python telemetry_mock.py

# Terminal 2: run the visualizer server
python visualizer_server.py

# Open browser
open http://localhost:7700
```

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  Running DropChannel system (or mock emitter)               │
│  Each participant writes: telemetry/{participant_id}.json   │
└───────────────────────────┬─────────────────────────────────┘
                            │ filesystem
                ┌───────────▼───────────┐
                │  visualizer_server.py │
                │  - polls telemetry/   │
                │  - joins topology     │
                │  - SSE /api/stream    │
                └───────────┬───────────┘
                            │ SSE (text/event-stream)
                ┌───────────▼───────────┐
                │  visualizer.html      │
                │  - renders pipeline   │
                │  - slot indicators    │
                │  - flow animations    │
                └───────────────────────┘
```

## Telemetry blob schema

Each participant writes a JSON file at `telemetry/{participant_id}.json`:

```json
{
  "participant_id": "node-1",
  "role": "node",
  "pipeline": "a_to_b",
  "recv_channel_id": "winch-atb-0-1",
  "send_channel_id": "winch-atb-1-2",
  "recv_occupied": false,
  "send_occupied": true,
  "state": "send_polling",
  "last_updated": "2025-03-16T12:00:00.000Z",
  "poll_interval_ms": 800
}
```

**Roles:** `originator` | `node` | `terminator`

**States:** `idle` | `recv_polling` | `send_polling` | `awaiting_ack` | `reading` | `offline`

**Topology reconstruction:** the server joins participants by matching
`send_channel_id` of one participant to `recv_channel_id` of the next.
No config files needed.

## Options

```
python telemetry_mock.py  --telemetry-dir ./telemetry  --tick-ms 400
python visualizer_server.py  --telemetry-dir ./telemetry  --port 7700
```

## Connecting to a real [dropchannel-py](https://github.com/dropchannel/dropchannel-py) system

Add telemetry emission to each node and client:

1. Give each participant a unique ID
2. Periodically write the blob above to the shared telemetry channel
   (using [Conveyer protocol](https://github.com/dropchannel/conveyer-protocol) semantics — overwrite-always, single slot)
3. Point the visualizer at the same telemetry directory

The mock emitter (`telemetry_mock.py`) demonstrates exactly what the
real integration needs to produce.
