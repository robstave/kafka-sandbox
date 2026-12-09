
`SPEC.md` — Kafka Go + Echo Sandbox
1. Overview & Goals
A lightweight, local developer sandbox for experimenting with Apache Kafka fundamentals—specifically partition routing via keys, batch producing, consumer groups, and real-time browser notifications—using a minimal containerized setup.
Core Workflow
A user enters an optional Partition Key and a Message Payload in the web UI, then sends either a single message or a batch of 5 messages.
The browser logs the sent items in an ephemeral, session-only table and sends a unified JSON list to the Go backend (`POST /api/messages`).
The Go backend writes the batch to a multi-partition Kafka topic (`sandbox-events`).
A background Go consumer reads the messages, stores the most recent $N$ messages in an in-memory ring buffer, and emits lightweight Server-Sent Events (`GET /api/events`) to connected browsers.
The browser debounces incoming SSE signals over a 1-second window and executes a single `GET /api/messages` fetch to refresh the consumer table.
---
2. Infrastructure & Tech Stack (`docker-compose.yml`)
Service	Image / Stack	Ports	Notes
`kafka`	`apache/kafka:4.3.1`	`9092` (internal)<br>`9094` (host loopback)	Single-node KRaft mode (no Zookeeper). The backend explicitly initializes the topic with 3 partitions.
`app`	Go 1.27.5 (`alpine` runtime)	`8333` (host and container)	Labstack Echo v4 HTTP server + `segmentio/kafka-go` client. Serves the embedded frontend from `public/`.
`kafka-ui` (optional)	`provectuslabs/kafka-ui`	`8081`	External visual inspection tool for verifying broker partitions, offsets, and consumer lag.

Echo listens on `0.0.0.0:8333`. Docker Compose publishes `8333:8333`
so a browser on another machine can open `http://<linux-machine-ip>:8333`.
The Linux host firewall must allow TCP port 8333 from the browser's network.

Repository Layout
```text
kafka-sandbox/
├── spec.md
├── docker-compose.yml
├── backend/
│   ├── Dockerfile
│   ├── go.mod
│   ├── main.go                 # Echo setup, topic initialization, graceful shutdown
│   ├── server.go               # API handlers and embedded frontend
│   ├── internal/
│   │   ├── kafka/
│   │   │   └── kafka.go        # Topic management, routing, writer and reader
│   │   ├── store/
│   │   │   └── ringbuffer.go   # Thread-safe in-memory slice (last 50 messages)
│   │   └── sse/
│   │       └── broker.go       # Client channel registry & poke broadcaster
│   └── public/
│       ├── index.html          # Single-page dashboard
│       └── assets/             # CSS and vanilla JavaScript
```
---
3. Kafka Configuration
Topic Name: `sandbox-events`
Partitions: `3` (`P0`, `P1`, `P2`) — explicitly created by the Go backend on startup if it does not exist.
Replication Factor: `1`
Partitioning Strategy:
Key provided (e.g., `user-42`): Uses Kafka's standard hash partitioner (`kafka.Hash{}`), guaranteeing all messages with the same key route to the exact same partition in strict offset order.
Key omitted / empty: Uses round-robin / least-bytes distribution across all 3 partitions.
Consumer Group ID: `sandbox-web-consumer`
---
4. Backend Specification (Go + Echo)
4.1 In-Memory Store
Structure: Thread-safe ring buffer (`sync.RWMutex`) capped at 50 items, stored newest-first.
Persistence: None. Restarting the `app` container clears the consumer memory table.
4.2 API Endpoints
`POST /api/messages` (Unified Single & Batch Producer)
Accepts a list of messages so single sends and batch sends share the exact same contract.
Request Body (`202 Accepted`):
```json
  {
    "messages": [
      { "key": "user-42", "payload": "Hello Kafka (#1)" },
      { "key": "user-42", "payload": "Hello Kafka (#2)" }
    ]
  }
  ```
Validation: Reject empty `messages` arrays (`400 Bad Request`).
The handler maps each entry to a Kafka message and sends the list with one synchronous `writer.WriteMessages(ctx, msgs...)` call. Kafka acknowledges writes per partition.
`GET /api/messages` (Fetch Consumed History)
Returns the current contents of the in-memory ring buffer.
Response (`200 OK`):
```json
  {
    "messages": [
      {
        "id": "8f14e45f",
        "partition": 1,
        "offset": 104,
        "key": "user-42",
        "payload": "Hello Kafka (#2)",
        "consumed_at": "13:32:06.012"
      }
    ]
  }
  ```
`GET /api/events` (SSE Notification Stream)
Lightweight invalidation stream ("poke" pattern) that carries no message payloads.
Headers:
`Content-Type: text/event-stream`
`Cache-Control: no-cache`
`Connection: keep-alive`
Event Format:
```text
  event: poke
  data: 1

  ```
Behavior: Whenever the background Kafka consumer reads a message and appends it to the ring buffer, it performs a non-blocking send to all registered SSE client channels and flushes the HTTP response writer.
`GET /api/health`
Response (`200 OK`): Returns broker connectivity status and active SSE subscriber count.
---
5. Frontend Specification (`index.html`)
5.1 Layout & Components
Two-column responsive dashboard:
Header Bar:
Displays active topic (`sandbox-events`), partition count (`3`), and live SSE connection indicator (`Connected` / `Disconnected`).
Displays real-time SSE debounce status (`Idle`, `Waiting 1.0s...`, `Fetching...`).
Left Panel — Producer:
Partition Key Input (optional): Text box allowing the user to specify a routing key (e.g., `user-42`).
Message Payload Input: Text box for message content (supports `Enter` key to send single).
Action Buttons:
`Send Single (1)` — Posts a 1-element `messages` array.
`Send Batch (5)` — Posts a 5-element `messages` array (appending `(#1)` through `(#5)` to the payload, or generating sample payloads if the input is blank; reuses the specified Partition Key across all 5 items if provided).
Sent from Browser Table (Ephemeral):
Stored strictly in JavaScript memory (`window` state)—disappears on page refresh or tab close.
Columns: `Time`, `Key`, `Payload`, `Batch` (`single` vs `batch(5)`).
Includes a `Clear local history` button.
Right Panel — Consumer Memory:
Controls & Telemetry: `Force Fetch` button plus live counters for `Pokes` received vs. `Fetches` executed.
Received by Go Consumer Table:
Hydrated on initial page load via `GET /api/messages` and refreshed via the debounced SSE trigger.
Columns: `Part / Off` (color-coded `P0`, `P1`, `P2` badge + `#offset`), `Key`, `Payload`, `Consumed`.
5.2 Client-Side SSE Rate Limiting (Coalescing Window)
To prevent a burst of consumed messages from triggering $N$ redundant HTTP requests:
Maintain a `fetchTimer` reference in the browser (`null` when idle) and a `DEBOUNCE_WINDOW_MS = 1000`.
When `EventSource` receives an `event: poke`:
Increment the `Pokes` UI counter.
If `fetchTimer !== null`, do nothing (absorb the signal into the active window).
If `fetchTimer === null`, start a `1000ms` `setTimeout`.
When the `1000ms` timer fires:
Reset `fetchTimer = null`.
Execute `GET /api/messages`, increment the `Fetches` counter, and re-render the Consumer table.
---
6. Acceptance Criteria & Milestones
[ ] M1 — Infrastructure: `docker compose up` starts Kafka (KRaft) and the Echo server cleanly, auto-creating `sandbox-events` with 3 partitions. A browser on another machine can load the app at `http://<linux-machine-ip>:8333`.
[ ] M2 — Single & Batch Loop: Typing a message and clicking `Send Single (1)` or `Send Batch (5)` writes to Kafka via `POST /api/messages` and populates the local Sent table.
[ ] M3 — Key Routing Verification: Sending a batch of 5 with a Partition Key (e.g., `order-99`) routes all 5 records to the same partition (`P0`, `P1`, or `P2`) with consecutive offsets; sending a batch with an empty key distributes records across multiple partitions.
[ ] M4 — Debounced Refresh: Sending a batch of 5 increments `Pokes` by 5 while coalescing into a single `GET /api/messages` fetch after 1 second.
[ ] M5 — Ephemeral vs. Server State: Refreshing the browser clears the left-hand Sent table while preserving the right-hand Consumer table (until the Go container restarts).
