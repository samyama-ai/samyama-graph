# Live Classroom Sessions: Lifecycle, Expiry & Security (`#2668`)

Live Classroom Sessions allow a seminar, lecture, or customer-workshop presenter in **Samyama Insight** (`VIS-03` / `VIS-14`) to broadcast an interactive graph workspace to dozens or hundreds of participants using a single shareable Session ID — without requiring participants to create accounts or hold database write credentials, and without dropping the room if the presenter's Wi-Fi or browser tab disconnects mid-presentation.

---

## 1. Architecture & Dual-Credential Security Model

A classroom session separates **viewer membership** (publicly shared on screen or in chat) from **presenter control** (kept solely by the host) using two cryptographically independent tokens:

| Credential | Format | Entropy | Holder | Capabilities |
|---|---|---|---|---|
| **Classroom Session ID** | `cls_<22 base62 chars>` | **128 bits** (`16` CSPRNG bytes) | Presenter & all participants | Join read-only classroom view, receive presenter cursor/layout/query frames, inspect allowed subgraph |
| **Presenter Control Token** | `clp_<43 base64url chars>` (or Ed25519 capability grant, `#2216`) | **256 bits** (`32` CSPRNG bytes) | Presenter only (persisted in `sessionStorage` / encrypted local vault) | Publish view & query updates, rejoin as host after disconnect, extend TTL, or explicitly **Stop** the session |

### Why 128-Bit Session IDs?
Short 4–6 digit PINs can be enumerated across active tenants in seconds. A 128-bit CSPRNG identifier (`cls_...`) gives $2^{128} \approx 3.4 \times 10^{38}$ possible IDs: even at $10^4$ guesses/second, brute-force room discovery has probability $< 10^{-30}$ over a 4-hour seminar, allowing zero-login participant join links (`https://graph.samyama.cloud/classroom/cls_...`) without exposing other tenants or sessions.

### Engine-Backed Read-Only Enforcement
When the presenter opens a classroom on tenant graph `<graph>`, the backend mints a scoped **Ed25519 capability grant** (`docs/CRYPTOGRAPHY.md`, `#2216`) bound to the session:
- `tenants`: `[<graph>]` (strict single-graph isolation; cross-tenant queries are refused with `403 Forbidden`),
- `ops`: `["read"]` (participants can never execute `CREATE`, `MERGE`, `SET`, `DELETE`, `DROP`, `CALL db.backup`, or administrative procedures),
- `exp`: session `expires_at` UNIX timestamp (enforced offline by the engine even if the UI relay restarts),
- `block_id`: revoked immediately when the presenter clicks **Stop Session** (`POST /api/auth/grants/{id}/revoke`).

All outbound node/edge properties streamed to participants pass through the engine's PII redaction policy (`src/pii.rs`) and `/api/subscribe` change-feed authorization (`#2647`).

---

## 2. Session Lifecycle & Host-Disconnect Persistence

```
  [Presenter: Create Session]
               │
               ▼
          ┌─────────┐   Host WS/SSE drops    ┌───────────────────┐
          │ ACTIVE  │ ─────────────────────► │ HOST_DISCONNECTED │
          └─────────┘ ◄───────────────────── └───────────────────┘
               │        Host reconnects                │
               │        with clp_... token             │
               │                                       │
   Presenter   │                           host_disconnect_ttl_secs
   clicks Stop │                           or max_ttl_secs elapsed
               ▼                                       ▼
          ┌─────────┐                             ┌─────────┐
          │ STOPPED │                             │ EXPIRED │
          └─────────┘                             └─────────┘
```

1. **`ACTIVE`**:
   - Presenter creates the room and receives `{ session_id, presenter_token, join_url, expires_at }`.
   - Participants join with `session_id` (no login required) and receive the initial graph snapshot plus real-time delta frames (`VIS-14`).
2. **`HOST_DISCONNECTED` (Survives Presenter Disconnect)**:
   - If the presenter refreshes their browser, switches networks, or loses connectivity, **the session does NOT terminate**.
   - Connected participants remain in the classroom viewing the last broadcast subgraph and can continue panning, zooming, and inspecting visible node/edge details.
   - New participants holding `session_id` can still join while the session is within its grace window.
   - When the presenter reconnects and presents `Authorization: Bearer <presenter_token>`, the session transitions back to `ACTIVE` under the same `session_id` without requiring participants to rejoin.
3. **`STOPPED` (Explicit Presenter Termination)**:
   - The session ends immediately when the presenter clicks **Stop Session**, revoking the underlying read-only capability grant, closing participant WebSocket/SSE streams with a `session_stopped` event, and recording a `5-minute` tombstone so late joiners receive `410 Gone` (`"Classroom session ended by presenter"`) rather than an ambiguous `404`.
4. **`EXPIRED` (Bounded TTL Safety Net)**:
   - If a presenter disconnects and never returns to click **Stop**, automatic expiry guarantees no classroom capability grant outlives its seminar window.

---

## 3. Expiry, TTL & Rate-Limit Parameters

| Parameter | Default | Allowed Range | Purpose |
|---|---|---|---|
| `max_ttl_secs` | `14,400` (`4 hours`) | `900 ..= 86,400` (`15 min – 24 h`) | Hard upper lifetime of a classroom session from creation (renewable once by presenter while `ACTIVE`) |
| `host_disconnect_ttl_secs` | `3,600` (`1 hour`) | `300 ..= max_ttl_secs` | Maximum time a session stays alive in `HOST_DISCONNECTED` without a presenter heartbeat before auto-expiring |
| `presenter_heartbeat_secs` | `15` | `5 ..= 60` | Keepalive cadence detecting host disconnect within `2 × heartbeat` |
| `stopped_tombstone_secs` | `300` (`5 minutes`) | `60 ..= 3,600` | Retains `STOPPED`/`EXPIRED` status metadata so late participants see a clear termination banner (`410 Gone`) |
| `max_participants` | `250` | `1 ..= 2,000` | Per-session concurrent participant stream cap preventing memory/fanout exhaustion |
| `join_attempt_rate_limit` | `10 / min / IP` | — | Throttles failed `cls_...` lookups per client IP |

---

## 4. Step-by-Step Operational Flow

### Step 1 — Presenter Starts a Live Classroom Session
1. Sign in to **Samyama Insight** (`https://graph.samyama.cloud`) and connect to the target Samyama graph instance.
2. Open **Live Classroom** from the left navigation rail and click **Start Session** (selecting optional duration, default `4 hours`).
3. Insight mints `session_id` (`cls_...`) and stores `presenter_token` (`clp_...`) in the presenter's browser storage, displaying the copyable **Session ID**, **Join Link**, and QR code.

### Step 2 — Participants Join Without Login
1. Participants open the shared **Join Link** (or paste `cls_...` into **Join Classroom**).
2. No account sign-in is prompted. The participant client opens a read-only subscription scoped to `cls_...` and renders the presenter's active graph canvas immediately.

### Step 3 — Presenter Runs Queries & Broadcasts Graph Explorations
1. As the presenter runs read-only analytical or real-time overlay queries, e.g.:
   ```cypher
   MATCH (h:Hub)-[r:CORRIDOR]->(d:Hub)
   RETURN h, r, d LIMIT 50
   ```
   every participant canvas receives the synchronized subgraph frame, layout focal point, and highlighted path overlays automatically.
2. Participants can inspect node properties locally on their canvas, while any direct write attempt using the participant credential is rejected by the engine (`Role::Read` / capability grant caveat).

### Step 4 — Presenter Disconnects and Rejoins Seamlesslessly
1. Suppose the presenter's laptop loses Wi-Fi mid-demo:
   - Participant screens stay live on the current graph view (displaying a subtle *"Presenter reconnecting…"* status pill).
2. Within `host_disconnect_ttl_secs` (`1 hour` default), the presenter reconnects on the same browser (auto-resuming via stored `clp_...`) or pastes their backed-up **Presenter Recovery Key** (`clp_...`) on a backup machine.
3. The session returns to `ACTIVE` on the **exact same `cls_...` Session ID** — zero participants need to refresh or enter a new ID.

### Step 5 — Presenter Explicitly Stops the Session
1. At the conclusion of the seminar, the presenter clicks **Stop Session**.
2. The server revokes the session's underlying read-only capability grant, broadcasts `{ "event": "session_stopped" }` to all participant streams, clears the presenter token from browser storage, and transitions the session ID to `410 Gone`.
