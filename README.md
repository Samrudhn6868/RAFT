# RAFT·DRAW — Distributed Real-Time Drawing Board

A collaborative whiteboard backed by a **Mini-RAFT consensus cluster** of three replicas. Multiple users draw simultaneously; all strokes are replicated across nodes before being broadcast to clients. Kill any node (even the leader) — the system keeps running.

---

## Architecture

```
Browser(s)
   │  WebSocket
   ▼
┌─────────┐   POST /append   ┌──────────┐
│ Gateway │ ───────────────► │ Leader   │ ◄──┐ heartbeat
│  :4000  │                  │ Replica  │    │ + log replication
└─────────┘                  └──────────┘    │
   │  broadcast                              │
   ▼                         ┌──────────┐    │
Browser(s)                   │ Follower │ ◄──┤
                             │ Replica  │    │
                             └──────────┘    │
                             ┌──────────┐    │
                             │ Follower │ ◄──┘
                             │ Replica  │
                             └──────────┘
```

### Services

| Service    | Port  | Role                                             |
|------------|-------|--------------------------------------------------|
| `frontend` | 3000  | Serves the HTML canvas UI                        |
| `gateway`  | 4000  | WebSocket server + leader routing                |
| `replica1` | 5001  | RAFT node                                        |
| `replica2` | 5002  | RAFT node                                        |
| `replica3` | 5003  | RAFT node                                        |

### Mini-RAFT Implementation

- **Election timeout**: random 500–800 ms
- **Heartbeat interval**: 150 ms
- **Quorum**: 2 of 3 nodes
- **Log replication**: Leader appends → sends AppendEntries to followers → commits on quorum ACK → gateway broadcasts

---

## Prerequisites

- **Docker Desktop** (Windows, Mac, or Linux)
- Docker Compose v2 (included with Docker Desktop)
- Ports 3000, 4000, 5001, 5002, 5003 free

---

## Quick Start

```bash
# 1. Clone / unzip the project
cd raft-draw

# 2. Build and start everything
docker-compose up --build

# 3. Open the app
# → http://localhost:3000
```

Wait ~5 seconds for the cluster to elect a leader, then start drawing.

---

## Hot Reload (Dev Mode)

All services use **nodemon** + **bind mounts**. Edit any `.js` or `.html` file and the relevant container restarts automatically — no rebuild needed.

---

## Testing Scenarios

### 1. Multi-user drawing
Open `http://localhost:3000` in two or more browser tabs. Draw in one — strokes appear in all others within milliseconds.

### 2. Kill the leader

```bash
# Find who is leader
curl http://localhost:4000/cluster-status

# Kill it (e.g. replica1 is leader)
docker stop replica1

# Watch the sidebar in the UI — within ~1 second a new leader is elected
# Keep drawing — no interruption
```

### 3. Restart a node (auto-sync)

```bash
docker start replica1
# replica1 rejoins, syncs its log via /sync-log, and becomes a follower
```

### 4. Verify no data loss

All strokes committed before a node failure are present in the logs of the surviving nodes. A restarted node syncs and catches up automatically.

---

## Useful curl Commands

```bash
# Cluster health
curl http://localhost:4000/cluster-status

# Gateway leader detection
curl http://localhost:4000/leader

# Individual node status
curl http://localhost:5001/status
curl http://localhost:5002/status
curl http://localhost:5003/status

# Manually append a stroke to the leader
curl -X POST http://localhost:5001/append \
  -H "Content-Type: application/json" \
  -d '{"data":{"color":"#7c5cfc","size":4,"points":[{"x":0.1,"y":0.1},{"x":0.5,"y":0.5}]}}'

# Request vote (for testing)
curl -X POST http://localhost:5001/request-vote \
  -H "Content-Type: application/json" \
  -d '{"term":99,"candidateId":"test","lastLogIndex":0,"lastLogTerm":0}'

# View a node log
curl http://localhost:5001/sync-log
```

---

## RAFT API Reference

| Endpoint               | Method | Description                                   |
|------------------------|--------|-----------------------------------------------|
| `/request-vote`        | POST   | RAFT vote request from candidate              |
| `/append-entries`      | POST   | Log replication + heartbeat from leader       |
| `/heartbeat`           | POST   | Lightweight heartbeat (subset of above)       |
| `/sync-log`            | GET    | Full log dump for node catch-up               |
| `/status`              | GET    | Node state (role, term, commit index, etc.)   |
| `/append`              | POST   | Client entry submission (gateway → leader)    |
| `/health`              | GET    | Health check                                  |

---

## Folder Structure

```
raft-draw/
├── docker-compose.yml
├── README.md
│
├── gateway/
│   ├── server.js          # WebSocket + leader routing
│   ├── package.json
│   └── Dockerfile
│
├── replica/               # Shared code used by all replicas
│   ├── raft.js            # Core RAFT state machine
│   ├── server.js          # Express HTTP server exposing RAFT API
│   ├── package.json
│   └── Dockerfile
│
├── replica1/              # replica1-specific config (Dockerfile + package.json)
├── replica2/
├── replica3/
│
└── frontend/
    ├── index.html         # Canvas UI (HTML + CSS + Vanilla JS)
    ├── server.js          # Static file server
    ├── package.json
    └── Dockerfile
```

> **Note**: `replica1`, `replica2`, and `replica3` all mount and run `./replica` code via Docker bind mounts. Their environment variables (`NODE_ID`, `PORT`, `PEERS`) differentiate them.

---

## Stopping the Cluster

```bash
docker-compose down

# Remove volumes too
docker-compose down -v
```

---

## Troubleshooting

| Problem | Solution |
|---------|----------|
| Port already in use | Free ports 3000, 4000, 5001-5003 |
| No leader elected | Wait 5–10 seconds; check `docker-compose logs replica1` |
| Canvas blank after reload | Strokes are in-memory; restart gateway resets committed log |
| WebSocket can't connect | Make sure gateway is up: `curl http://localhost:4000/health` |
| Strokes not syncing | Check gateway logs for leader routing errors |

---

## How It Works (Deep Dive)

### Leader Election
Each node starts as a **follower** with a random election timeout (500–800ms). If no heartbeat is received before timeout, the node becomes a **candidate**, increments its term, votes for itself, and requests votes from peers. A node winning ≥ 2 votes (majority of 3) becomes **leader** and starts sending heartbeats every 150ms.

### Log Replication
When the gateway receives a stroke:
1. It finds the current leader via `/status` polling
2. POSTs the stroke to `/append` on the leader
3. The leader appends to its log and calls `AppendEntries` on all followers
4. Once ≥ 2 nodes acknowledge, the entry is **committed**
5. The gateway broadcasts the committed stroke to all WebSocket clients

### Fault Tolerance
- **Leader dies**: Followers time out, elect a new leader in < 1s
- **Follower dies**: Quorum of 2 still satisfied, system continues
- **Follower restarts**: Calls `/sync-log` on peers to catch up, then rejoins
- **Network partition**: Minority partition can't elect leader (needs 2 votes), so only the majority partition stays active
