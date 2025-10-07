\
from collections import deque, defaultdict
from dataclasses import dataclass, field
from typing import Dict, Deque, Tuple, Optional, Any
import time
import json

@dataclass
class SensorWindow:
    # Store (timestamp_ms, value) limited by time window checks done by processor
    readings: Deque[Tuple[int, float]] = field(default_factory=deque)
    last_seen_ms: int = 0
    failure_count: int = 0
    last_value: Optional[float] = None
    last_motion_detect_ms: Optional[int] = None  # for motion sensors

class ProcessorState:
    def __init__(self):
        self.sensors: Dict[str, SensorWindow] = {}
        # map from "floor=3|room=conference_a" -> latest snapshot per sensor_type
        self.location_latest: Dict[str, Dict[str, Tuple[int, float]]] = defaultdict(dict)

    def get_or_create(self, sensor_id: str) -> SensorWindow:
        if sensor_id not in self.sensors:
            self.sensors[sensor_id] = SensorWindow()
        return self.sensors[sensor_id]

    def persist(self, path: str):
        obj = {
            "sensors": {
                sid: {
                    "readings": list(window.readings),
                    "last_seen_ms": window.last_seen_ms,
                    "failure_count": window.failure_count,
                    "last_value": window.last_value,
                    "last_motion_detect_ms": window.last_motion_detect_ms,
                }
                for sid, window in self.sensors.items()
            },
            "location_latest": {
                loc: {stype: (ts, val) for stype, (ts, val) in latest.items()}
                for loc, latest in self.location_latest.items()
            }
        }
        with open(path, "w") as f:
            json.dump(obj, f)

    def restore(self, path: str):
        try:
            with open(path, "r") as f:
                obj = json.load(f)
        except FileNotFoundError:
            return
        self.sensors.clear()
        for sid, w in obj.get("sensors", {}).items():
            sw = SensorWindow()
            sw.readings = deque((tuple(x) for x in w.get("readings", [])))
            sw.last_seen_ms = w.get("last_seen_ms", 0)
            sw.failure_count = w.get("failure_count", 0)
            sw.last_value = w.get("last_value", None)
            sw.last_motion_detect_ms = w.get("last_motion_detect_ms", None)
            self.sensors[sid] = sw
        self.location_latest.clear()
        for loc, latest in obj.get("location_latest", {}).items():
            self.location_latest[loc] = {stype: tuple(v) for stype, v in latest.items()}
