"""
Locust load test for the notification service.

Simulates realistic traffic patterns:
1. WebSocket users connect and maintain connections (simulating real clients).
2. API users send notifications via POST /notify.
3. Measures end-to-end delivery latency: time from POST /notify to WebSocket push.

Usage:
    locust -f scripts/locustfile.py --host http://localhost:8000

    Or headless mode:
    locust -f scripts/locustfile.py --host http://localhost:8000 \
           --users 100 --spawn-rate 10 --run-time 60s --headless

Metrics reported:
- p50, p95, p99 delivery latency
- Notification throughput (messages/sec)
- WebSocket connection success rate
"""

import json
import time
import uuid
import logging
from typing import Optional

import websocket
from locust import HttpUser, task, between, events
from locust.runners import MasterRunner

logger = logging.getLogger(__name__)

# Shared storage for latency measurements
# Key: notification_id, Value: timestamp when POST /notify was sent
_send_timestamps: dict[str, float] = {}

# Delivery latency samples (milliseconds)
_latency_samples: list[float] = []


class NotificationSender(HttpUser):
    """
    Simulates an API client sending notifications.

    Sends a notification every 0.5-1.5 seconds to a randomly assigned user.
    """
    wait_time = between(0.5, 1.5)

    def on_start(self):
        """Assign target user IDs for this sender."""
        self.target_users = [f"loadtest-user-{i}" for i in range(100)]

    @task(weight=10)
    def send_notification(self):
        """POST /api/v1/notify with timing metadata."""
        notification_id = str(uuid.uuid4())
        target_user = self.target_users[hash(notification_id) % len(self.target_users)]

        # Record send timestamp for latency calculation
        _send_timestamps[notification_id] = time.time()

        payload = {
            "user_ids": [target_user],
            "title": f"Load Test #{notification_id[:8]}",
            "message": "This is a load test notification",
            "type": "info",
        }

        with self.client.post(
            "/api/v1/notify",
            json=payload,
            catch_response=True,
            name="/api/v1/notify",
        ) as response:
            if response.status_code == 202:
                response.success()
            else:
                response.failure(f"Status {response.status_code}: {response.text}")

    @task(weight=3)
    def get_notifications(self):
        """GET notification history — simulates a user checking their inbox."""
        user_id = f"loadtest-user-{hash(time.time()) % 100}"
        self.client.get(
            f"/api/v1/notifications/{user_id}",
            name="/api/v1/notifications/[user_id]",
        )

    @task(weight=1)
    def get_stats(self):
        """GET user stats — less frequent than other operations."""
        user_id = f"loadtest-user-{hash(time.time()) % 100}"
        self.client.get(
            f"/api/v1/stats/{user_id}",
            name="/api/v1/stats/[user_id]",
        )

    @task(weight=1)
    def health_check(self):
        """Periodic health checks."""
        self.client.get("/health")


class WebSocketUser(HttpUser):
    """
    Simulates a WebSocket client receiving notifications.

    Connects via WebSocket, listens for notifications, and measures
    delivery latency by comparing the receive timestamp against the
    send timestamp recorded by NotificationSender.
    """
    wait_time = between(1, 3)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.ws: Optional[websocket.WebSocket] = None
        self.user_id: str = ""

    def on_start(self):
        """Establish WebSocket connection."""
        self.user_id = f"loadtest-user-{hash(id(self)) % 100}"

        # Convert HTTP host to WebSocket URL
        ws_url = self.host.replace("http://", "ws://").replace("https://", "wss://")

        start_time = time.time()
        try:
            self.ws = websocket.create_connection(
                f"{ws_url}/ws/{self.user_id}",
                timeout=10,
            )
            # Set non-blocking so receive doesn't hang forever
            self.ws.settimeout(0.5)

            elapsed = (time.time() - start_time) * 1000
            events.request.fire(
                request_type="WebSocket",
                name="connect",
                response_time=elapsed,
                response_length=0,
                exception=None,
                context={},
            )
            logger.info(f"WebSocket connected for {self.user_id}")

        except Exception as e:
            elapsed = (time.time() - start_time) * 1000
            events.request.fire(
                request_type="WebSocket",
                name="connect",
                response_time=elapsed,
                response_length=0,
                exception=e,
                context={},
            )

    @task
    def receive_notifications(self):
        """
        Listen for incoming WebSocket messages.
        Calculates delivery latency when a notification arrives.
        """
        if not self.ws:
            return

        try:
            message = self.ws.recv()
            receive_time = time.time()

            if message:
                data = json.loads(message)

                # Calculate end-to-end delivery latency
                notification_id = data.get("data", {}).get("id", "")
                send_time = _send_timestamps.pop(notification_id, None)

                if send_time:
                    latency_ms = (receive_time - send_time) * 1000
                    _latency_samples.append(latency_ms)

                    events.request.fire(
                        request_type="WebSocket",
                        name="notification_received",
                        response_time=latency_ms,
                        response_length=len(message),
                        exception=None,
                        context={},
                    )

        except websocket.WebSocketTimeoutException:
            # No message available — this is normal, not an error
            pass
        except Exception as e:
            events.request.fire(
                request_type="WebSocket",
                name="notification_received",
                response_time=0,
                response_length=0,
                exception=e,
                context={},
            )

    def on_stop(self):
        """Clean up WebSocket connection."""
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass


@events.quitting.add_listener
def print_latency_report(environment, **kwargs):
    """
    Print delivery latency percentiles when the test ends.
    This is the key metric for a real-time notification system.
    """
    if not _latency_samples:
        logger.info("No latency samples collected")
        return

    sorted_samples = sorted(_latency_samples)
    count = len(sorted_samples)

    def percentile(p):
        idx = int(count * p / 100)
        return sorted_samples[min(idx, count - 1)]

    print("\n" + "=" * 60)
    print("DELIVERY LATENCY REPORT")
    print("=" * 60)
    print(f"  Samples:  {count}")
    print(f"  p50:      {percentile(50):.1f} ms")
    print(f"  p95:      {percentile(95):.1f} ms")
    print(f"  p99:      {percentile(99):.1f} ms")
    print(f"  Min:      {sorted_samples[0]:.1f} ms")
    print(f"  Max:      {sorted_samples[-1]:.1f} ms")
    print(f"  Avg:      {sum(sorted_samples) / count:.1f} ms")
    print("=" * 60 + "\n")
