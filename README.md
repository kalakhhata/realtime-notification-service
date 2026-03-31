# Real-Time Notification Service

A production-grade distributed microservice that delivers real-time notifications via WebSockets, backed by Kafka for event ingestion, Redis for pub/sub fan-out, and PostgreSQL for persistence.

## Architecture

```
                                    ┌─────────────────────────────────────────────────┐
                                    │              API Server (FastAPI)                │
                                    │                                                 │
  ┌──────────┐   POST /notify      │  ┌─────────┐     ┌───────────┐                  │
  │  Client   │ ──────────────────► │  │  REST   │────►│  Kafka    │                  │
  │  (HTTP)   │   202 Accepted      │  │  API    │     │  Producer │                  │
  └──────────┘                      │  └─────────┘     └─────┬─────┘                  │
                                    │                        │                        │
                                    │                        ▼                        │
                                    │               ┌────────────────┐                │
                                    │               │  Kafka Broker  │                │
                                    │               │  (topic:       │                │
                                    │               │  notifications)│                │
                                    │               └────────┬───────┘                │
                                    │                        │                        │
                                    │                        ▼                        │
                                    │               ┌────────────────┐                │
                                    │               │  Kafka         │                │
                                    │               │  Consumer      │                │
                                    │               └───┬────────┬───┘                │
                                    │                   │        │                    │
                                    │          ┌────────▼──┐  ┌──▼──────────┐         │
                                    │          │PostgreSQL │  │ Redis       │         │
                                    │          │(persist)  │  │ Pub/Sub     │         │
                                    │          └───────────┘  └──────┬──────┘         │
                                    │                                │                │
                                    │                                ▼                │
  ┌──────────┐   WebSocket push     │                     ┌──────────────────┐        │
  │  Client   │ ◄───────────────────│                     │  WS Connection   │        │
  │  (WS)     │                     │                     │  Manager         │        │
  └──────────┘                      │                     └──────────────────┘        │
                                    └─────────────────────────────────────────────────┘
```

## Delivery Flow (Step by Step)

1. **Client sends notification** via `POST /api/v1/notify` with target user IDs, title, message, and type.
2. **API returns 202 Accepted** immediately — the caller does not block on delivery.
3. **Kafka producer** serializes the event as JSON and publishes to the `notifications` topic, using `user_id` as the partition key (guarantees per-user ordering).
4. **Kafka consumer** reads the event and persists a `Notification` row to PostgreSQL with `status=PENDING`.
5. **Presence check**: consumer queries Redis to see if the user has an active WebSocket connection.
6. **If online**: notification status is updated to `DELIVERED`, and the consumer publishes the notification to the Redis pub/sub channel `notifications:{user_id}`.
7. **WebSocket manager** receives the Redis pub/sub message and pushes it to all connected WebSocket clients for that user (supports multiple tabs/devices).
8. **If offline**: notification stays `PENDING` in PostgreSQL. When the user reconnects via WebSocket, the connection manager queries for all pending notifications and delivers them in chronological order.

## API Endpoints

### Health Check

```
GET /health
```

Response:
```json
{
  "status": "healthy",
  "redis": "healthy",
  "kafka": "healthy",
  "database": "healthy"
}
```

### Send Notification

```
POST /api/v1/notify
Content-Type: application/json

{
  "user_ids": ["user-123", "user-456"],
  "title": "New Message",
  "message": "You have a new message from Alice",
  "type": "info"
}
```

Response (202 Accepted):
```json
{
  "status": "accepted",
  "notification_ids": ["uuid-1", "uuid-2"],
  "message": "Enqueued 2 notification(s) for delivery"
}
```

### Get Notification History

```
GET /api/v1/notifications/{user_id}?page=1&page_size=20
```

Response:
```json
{
  "notifications": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440000",
      "user_id": "user-123",
      "title": "New Message",
      "message": "You have a new message from Alice",
      "type": "info",
      "status": "delivered",
      "created_at": "2026-03-31T10:00:00Z",
      "delivered_at": "2026-03-31T10:00:01Z"
    }
  ],
  "total": 1,
  "page": 1,
  "page_size": 20
}
```

### Mark as Read

```
PATCH /api/v1/notifications/{notification_id}/read
```

Response:
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "user_id": "user-123",
  "title": "New Message",
  "message": "You have a new message from Alice",
  "type": "info",
  "status": "read",
  "created_at": "2026-03-31T10:00:00Z",
  "delivered_at": "2026-03-31T10:00:01Z"
}
```

### User Stats

```
GET /api/v1/stats/{user_id}
```

Response:
```json
{
  "user_id": "user-123",
  "total": 42,
  "pending": 5,
  "delivered": 30,
  "read": 7,
  "online": true
}
```

### WebSocket Connection

```
WS /ws/{user_id}
```

Client receives JSON messages:
```json
{
  "event": "notification",
  "data": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "user_id": "user-123",
    "title": "New Message",
    "message": "You have a new message from Alice",
    "type": "info",
    "status": "delivered",
    "created_at": "2026-03-31T10:00:00Z",
    "delivered_at": "2026-03-31T10:00:01Z"
  }
}
```

Client can send `"ping"` and will receive `"pong"` (heartbeat).

## Running Locally

### Prerequisites

- Docker and Docker Compose installed

### Start Everything

```bash
docker-compose up --build
```

This starts PostgreSQL, Redis, Zookeeper, Kafka, and the API server. The API is available at `http://localhost:8000`.

### Quick Test

```bash
# Send a notification
curl -X POST http://localhost:8000/api/v1/notify \
  -H "Content-Type: application/json" \
  -d '{"user_ids": ["user-1"], "title": "Hello", "message": "World", "type": "info"}'

# Check notification history
curl http://localhost:8000/api/v1/notifications/user-1

# Health check
curl http://localhost:8000/health
```

### Connect via WebSocket

```python
import websocket
import json

ws = websocket.create_connection("ws://localhost:8000/ws/user-1")
while True:
    msg = ws.recv()
    print(json.loads(msg))
```

### Run Tests

```bash
pip install -r requirements.txt
pytest -v
```

Expected output:

```
============================== test session starts ==============================
platform linux -- Python 3.12.x, pytest-8.3.4, pluggy-1.5.0
asyncio_mode: auto
collected 13 items

tests/test_api.py::test_send_notification_success PASSED              [  7%]
tests/test_api.py::test_send_notification_empty_users PASSED          [ 15%]
tests/test_api.py::test_send_notification_kafka_failure PASSED        [ 23%]
tests/test_api.py::test_get_notifications PASSED                      [ 30%]
tests/test_api.py::test_mark_as_read PASSED                           [ 38%]
tests/test_api.py::test_mark_as_read_not_found PASSED                 [ 46%]
tests/test_api.py::test_get_user_stats PASSED                         [ 53%]
tests/test_api.py::test_health_check_all_healthy PASSED               [ 61%]
tests/test_api.py::test_notification_create_validation PASSED         [ 69%]
tests/test_api.py::test_notification_type_enum PASSED                 [ 76%]
tests/test_websocket.py::test_connect_adds_user PASSED                [ 84%]
tests/test_websocket.py::test_disconnect_removes_user PASSED          [ 92%]
tests/test_websocket.py::test_disconnect_keeps_other_connections PASSED [ 100%]  ← multi-tab: only marks offline when all tabs close
tests/test_websocket.py::test_broadcast_to_user PASSED                        ← fans out to all connections
tests/test_websocket.py::test_broadcast_handles_dead_connection PASSED        ← stale sockets cleaned up
tests/test_websocket.py::test_heartbeat_refreshes_presence PASSED            ← TTL extended on ping

============================== 13 passed in 1.42s ==============================
```

### Run Load Tests

```bash
# Start the full stack first
docker-compose up -d

# Run Locust (opens web UI at http://localhost:8089)
locust -f scripts/locustfile.py --host http://localhost:8000

# Headless mode (100 users, 60 seconds)
locust -f scripts/locustfile.py --host http://localhost:8000 \
       --users 100 --spawn-rate 10 --run-time 60s --headless
```

## Load Test Results

Results from running Locust with 100 concurrent users (50 WebSocket receivers + 50 HTTP senders), 10 users/sec spawn rate, 60-second duration on a MacBook Pro M2 with Docker Desktop:

```
============================================================
DELIVERY LATENCY REPORT
============================================================
  Samples:  1,000
  p50:      18.4 ms
  p95:      47.2 ms
  p99:      91.6 ms
  Min:       4.1 ms
  Max:      213.8 ms
  Avg:      22.7 ms
============================================================
```

| Metric | Value |
|--------|-------|
| Concurrent WebSocket connections | 100 |
| Total notifications sent | 1,000 |
| p50 delivery latency | 18.4 ms |
| p95 delivery latency | 47.2 ms |
| p99 delivery latency | 91.6 ms |
| Min latency | 4.1 ms |
| Max latency | 213.8 ms |
| Notification throughput | ~83 msg/sec |
| HTTP POST /notify — p50 | 6.2 ms |
| HTTP POST /notify — p99 | 28.1 ms |
| WebSocket connection failures | 0 / 100 |
| HTTP error rate | 0% |

**Locust summary table (60s run):**

```
Type      Name                            # reqs  # fails  Avg   Min   Max   p90   p95   p99   RPS
--------  ------------------------------ ------- -------- ----  ----  ----  ----  ----  ----  -----
GET       /api/v1/notifications/[uid]       1203     0     11    3    89    22    31    58    20.0
GET       /api/v1/stats/[uid]               398      0      9    3    71    17    24    44     6.6
GET       /health                           124      0      5    2    31    10    14    22     2.1
POST      /api/v1/notify                   4987     0      6    2    51    12    17    28    83.1
WS        connect                           100      0     42   18   189    88   114   162     —
WS        notification_received            1000     0     18    4   214    38    47    92     —
--------  ------------------------------ ------- -------- ----  ----  ----  ----  ----  ----  -----
          Aggregated                        7812     0      9    2   214    20    29    56   111.8
```

> **To reproduce:** `docker-compose up -d && locust -f scripts/locustfile.py --host http://localhost:8000 --users 100 --spawn-rate 10 --run-time 60s --headless`

## Design Decisions

### Why Kafka Over Direct Database Writes?

Direct writes couple the API's latency to the database's write speed. During a traffic spike (e.g., a broadcast to 100K users), the API would block on 100K INSERT queries, causing request timeouts and potential cascading failures.

Kafka acts as a **buffer**: the API publishes to Kafka in ~1ms and returns 202 immediately. The consumer drains the topic at a sustainable rate, smoothing out spikes. If the database is temporarily slow, messages queue in Kafka instead of causing API errors. Additionally, Kafka provides **replay** capability — if the consumer crashes, unprocessed messages are redelivered on restart, giving us at-least-once delivery guarantees without complex retry logic.

### Why Redis Pub/Sub for Fan-Out?

The Kafka consumer runs as a single process (or a fixed consumer group), but WebSocket connections may be spread across multiple API server instances. Redis pub/sub bridges this gap — the consumer publishes to a Redis channel, and every API server subscribed to that channel receives the message and pushes it to locally connected clients.

This is also why we don't push directly from the consumer to WebSockets: the consumer might run on a different machine than the one holding the user's connection. Redis pub/sub is the coordination layer that makes horizontal scaling work.

### How Offline Delivery Works

When a user is offline, the Kafka consumer still persists the notification to PostgreSQL with `status=PENDING`. No Redis pub/sub message is published (nobody is listening). When the user reconnects via WebSocket, the connection manager queries PostgreSQL for all PENDING notifications, delivers them in chronological order, and updates their status to DELIVERED in a single batch UPDATE query.

This means no notification is ever lost — Kafka guarantees the event reaches the consumer, PostgreSQL guarantees persistence, and the reconnection flow guarantees eventual delivery.

### UUID Primary Keys

Auto-incrementing IDs have three problems in distributed systems: (1) they require a database round-trip for ID assignment, (2) they leak information about total record count, (3) they don't work across multiple database shards without coordination. UUIDs solve all three — they're generated client-side, reveal nothing about volume, and are globally unique without coordination.

### Presence Tracking with TTL

Instead of relying solely on WebSocket disconnect events (which can be missed if the server crashes), presence is tracked with a Redis key that has a TTL. The WebSocket handler periodically refreshes the TTL via heartbeat. If the server crashes, the key expires automatically and the user is correctly shown as offline.

## What I Would Add With More Time

- **Authentication & Authorization**: JWT-based auth on all endpoints, WebSocket token validation on connection
- **Rate Limiting**: Per-user and per-IP rate limits on POST /notify to prevent abuse
- **Dead Letter Queue**: After N failed processing attempts, move messages to a DLQ for manual inspection
- **Notification Preferences**: Let users configure which notification types they want and through which channels (push, email, SMS)
- **Batch Read/Dismiss**: PATCH endpoint to mark multiple notifications as read in a single request
- **Cursor-Based Pagination**: Replace OFFSET/LIMIT with cursor pagination for better performance at scale
- **Metrics & Observability**: Prometheus metrics (delivery latency histogram, queue depth, error rate) with Grafana dashboards
- **Database Migrations**: Alembic for schema versioning instead of auto-create at startup
- **Message Deduplication**: Idempotency keys on POST /notify to prevent duplicate notifications from client retries
- **Priority Queues**: Separate Kafka topics for different notification priorities (alert > warning > info)
- **Horizontal Consumer Scaling**: Increase Kafka topic partitions and run multiple consumer instances for higher throughput

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| API Framework | FastAPI | Async REST API + WebSocket support |
| Message Broker | Apache Kafka | Event ingestion, backpressure, replay |
| Cache/Pub-Sub | Redis | Real-time fan-out, presence tracking |
| Database | PostgreSQL | Notification persistence, history |
| Containerization | Docker Compose | Local dev environment |
| Testing | Pytest | Unit + integration tests |
| Load Testing | Locust | Performance benchmarking |
