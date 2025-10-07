\
from dataclasses import dataclass
from typing import Dict, Any, Optional, List
import time

@dataclass
class Alert:
    level: str              # INFO, WARNING, CRITICAL
    sensor_id: str
    sensor_type: str
    location_key: str       # e.g., "floor=3|room=conference_a"
    message: str
    timestamp_ms: int
    context: dict

class AlertSink:
    """Base class for alert sinks (e.g., console, file, webhook)."""
    def emit(self, alert: Alert):
        raise NotImplementedError()

class ConsoleAlertSink(AlertSink):
    def __init__(self, rate_limit_window_sec: int = 300):
        self.last_emitted: Dict[str, float] = {}
        self.rate_limit_window_sec = rate_limit_window_sec

    def _key(self, alert: Alert) -> str:
        return f"{alert.sensor_id}:{alert.level}:{alert.sensor_type}"

    def emit(self, alert: Alert):
        k = self._key(alert)
        now = time.time()
        last = self.last_emitted.get(k, 0.0)
        if now - last < self.rate_limit_window_sec:
            return  # rate-limited
        self.last_emitted[k] = now
        # Print compact single-line JSON for easy parsing/logging
        print({
            "level": alert.level,
            "sensor_id": alert.sensor_id,
            "sensor_type": alert.sensor_type,
            "location": alert.location_key,
            "message": alert.message,
            "ts": alert.timestamp_ms,
            "context": alert.context
        })

class AggregatingAlertSink(AlertSink):
    """Group related alerts from the same location in a short time window."""
    def __init__(self, base_sink: AlertSink, window_sec: int = 60):
        self.base = base_sink
        self.window = window_sec
        self.bucket: Dict[str, List[Alert]] = {}
        self.bucket_start: Dict[str, float] = {}

    def emit(self, alert: Alert):
        loc = alert.location_key
        now = time.time()
        if loc not in self.bucket:
            self.bucket[loc] = [alert]
            self.bucket_start[loc] = now
            return
        # If window hasn't elapsed, keep aggregating
        if now - self.bucket_start[loc] <= self.window:
            self.bucket[loc].append(alert)
        else:
            # Flush previous and start new
            self._flush_location(loc)
            self.bucket[loc] = [alert]
            self.bucket_start[loc] = now

    def flush_expired(self):
        now = time.time()
        expired = [loc for loc, start in self.bucket_start.items() if now - start > self.window]
        for loc in expired:
            self._flush_location(loc)

    def _flush_location(self, loc: str):
        alerts = self.bucket.get(loc, [])
        if not alerts:
            return
        # Build an aggregate alert message
        levels = sorted(set(a.level for a in alerts), key=lambda x: ["INFO","WARNING","CRITICAL"].index(x))
        highest = levels[-1]
        summary = {
            "count": len(alerts),
            "by_type": {},
            "messages": [a.message for a in alerts]
        }
        for a in alerts:
            summary["by_type"].setdefault(a.sensor_type, 0)
            summary["by_type"][a.sensor_type] += 1
        # Use the most recent alert to carry ids/timestamp
        latest = max(alerts, key=lambda a: a.timestamp_ms)
        aggregate = Alert(
            level=highest,
            sensor_id=latest.sensor_id,
            sensor_type="aggregate",
            location_key=loc,
            message=f"Aggregated {len(alerts)} alerts (highest={highest})",
            timestamp_ms=latest.timestamp_ms,
            context=summary
        )
        self.base.emit(aggregate)
        # clear
        self.bucket.pop(loc, None)
        self.bucket_start.pop(loc, None)
