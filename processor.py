\
import json, time, signal, threading
from collections import deque
from typing import Dict, Any, Tuple
from alerts import Alert, ConsoleAlertSink, AggregatingAlertSink
from state import ProcessorState
import math

class StreamProcessor:
    def __init__(self, config: Dict[str, Any]):
        self.cfg = config
        self.state = ProcessorState()
        self.running = False
        base_sink = ConsoleAlertSink(rate_limit_window_sec=self.cfg["general"]["alert_rate_limit_window_sec"])
        self.alert_sink = AggregatingAlertSink(base_sink, window_sec=self.cfg["general"]["alert_aggregation_window_sec"])
        self._flusher_thread = None

    # === Utility helpers ===
    @staticmethod
    def _loc_key(loc: Dict[str, Any]) -> str:
        return f"floor={loc.get('floor')}|room={loc.get('room')}"

    def _is_business_hours(self, ts_ms: int) -> bool:
        t = time.localtime(ts_ms/1000.0)
        hour = t.tm_hour
        return self.cfg["general"]["business_hours"]["start_hour"] <= hour < self.cfg["general"]["business_hours"]["end_hour"]

    def _is_after_hours_late(self, ts_ms: int) -> bool:
        t = time.localtime(ts_ms/1000.0)
        # weekday 0-6: Monday=0
        if t.tm_wday < 5 and t.tm_hour >= self.cfg["general"]["after_hours_warning_hour"]:
            return True
        return False

    def _emit(self, level: str, sensor_id: str, sensor_type: str, loc_key: str, message: str, ts_ms: int, ctx: dict):
        alert = Alert(level=level, sensor_id=sensor_id, sensor_type=sensor_type,
                      location_key=loc_key, message=message, timestamp_ms=ts_ms, context=ctx)
        self.alert_sink.emit(alert)

    # === Detection Algorithms ===
    def _check_temperature(self, sid: str, loc_key: str, ts_ms: int, value: float, window: deque):
        thr = self.cfg["thresholds"]["temperature"]
        # keep only last N seconds of readings for sudden jump check
        window.append((ts_ms, value))
        while window and ts_ms - window[0][0] > thr["sudden_jump_window_sec"] * 1000:
            window.popleft()

        # sudden change > 5C in under 2 minutes
        for (old_ts, old_val) in window:
            if abs(value - old_val) > thr["sudden_jump_delta_c"] and ts_ms - old_ts <= thr["sudden_jump_window_sec"]*1000:
                self._emit("CRITICAL", sid, "temperature", loc_key, f"Sudden temp change {old_val:.1f}→{value:.1f}°C under 2min",
                           ts_ms, {"old": old_val, "new": value, "delta": value-old_val})
                break

        # out of range for >10 minutes
        in_range = thr["range_min_c"] <= value <= thr["range_max_c"]
        # mark first time out of range
        sw = self.state.get_or_create(sid)
        if in_range:
            sw.last_out_of_range_start = None
        else:
            if not hasattr(sw, "last_out_of_range_start") or sw.last_out_of_range_start is None:
                sw.last_out_of_range_start = ts_ms
            elif ts_ms - sw.last_out_of_range_start > thr["out_of_range_duration_sec"]*1000:
                self._emit("WARNING", sid, "temperature", loc_key,
                           f"Temperature outside {thr['range_min_c']}-{thr['range_max_c']}°C for >10min (now {value:.1f}°C)",
                           ts_ms, {"value": value})

    def _check_motion(self, sid: str, loc_key: str, ts_ms: int, value: float):
        sw = self.state.get_or_create(sid)
        if value >= 1:
            sw.last_motion_detect_ms = ts_ms

        # stuck motion during business hours
        if self._is_business_hours(ts_ms):
            last = sw.last_motion_detect_ms or 0
            if ts_ms - last > self.cfg["thresholds"]["motion"]["stuck_no_motion_sec"] * 1000:
                self._emit("INFO", sid, "motion", loc_key, "Stuck motion sensor (no movement >30min during business hours)",
                           ts_ms, {"last_motion_ms": last})

        # unusual motion after 10 PM on weekdays
        if self._is_after_hours_late(ts_ms) and value >= 1:
            self._emit("WARNING", sid, "motion", loc_key, "Motion detected after 10 PM on a weekday",
                       ts_ms, {"value": value})

    def _comfort_index(self, temp_c: float, humidity: float) -> float:
        # Simple approximation for "feels like": temp + 0.1*(humidity-50)/ (clamped) 
        # (For demo; not full heat-index formula)
        return temp_c + max(-5, min(5, 0.1*(humidity - 50)))

    def _check_correlation(self, loc_key: str, ts_ms: int):
        latest = self.state.location_latest.get(loc_key, {})
        # air quality drop + recent motion -> escalate
        a = latest.get("air_quality")
        m = latest.get("motion")
        if a and m:
            a_ts, a_val = a
            m_ts, m_val = m
            if a_val >= self.cfg["thresholds"]["air_quality"]["poor_threshold"] and \
               ts_ms - m_ts <= self.cfg["correlation"]["motion_recent_window_sec"]*1000 and m_val >= 1:
                # escalate to CRITICAL
                # sensor_id here is unknown; use "correlation" pseudo-id
                self._emit("CRITICAL", "correlation", "air_quality+motion", loc_key,
                           f"Poor air quality ({a_val:.0f}) with recent motion", ts_ms,
                           {"air_quality": a_val, "motion_recent_ms": m_ts})

        # temp + humidity comfort
        t = latest.get("temperature")
        h = latest.get("humidity")
        if t and h:
            _, temp = t; _, hum = h
            ci = self._comfort_index(temp, hum)
            if ci >= self.cfg["correlation"]["comfort_index_warn_threshold"]:
                self._emit("INFO", "correlation", "comfort_index", loc_key,
                           f"Comfort index high: feels like {ci:.1f}°C", ts_ms,
                           {"temp": temp, "humidity": hum, "comfort_index": ci})

    # === Public API ===
    def start(self):
        self.running = True
        # background thread to flush aggregations periodically
        def _flusher():
            while self.running:
                time.sleep(self.cfg["performance"]["aggregation_flush_interval_ms"]/1000.0)
                self.alert_sink.flush_expired()
        self._flusher_thread = threading.Thread(target=_flusher, daemon=True)
        self._flusher_thread.start()

    def stop(self):
        self.running = False
        if self._flusher_thread:
            self._flusher_thread.join(timeout=self.cfg["general"]["graceful_shutdown_timeout_sec"])
        # persist
        self.state.persist(self.cfg["general"]["persistence_file"])

    def restore(self):
        self.state.restore(self.cfg["general"]["persistence_file"])

    def process_event_json(self, line: str):
        try:
            evt = json.loads(line)
        except Exception:
            return  # malformed
        # Basic validation
        sid = evt.get("sensor_id"); stype = evt.get("sensor_type"); val = evt.get("value")
        ts = evt.get("timestamp"); loc = evt.get("location", {})
        if not (sid and stype and ts and isinstance(loc, dict)):
            return
        if val is None and stype != "motion":
            # treat as heartbeat or malformed
            sw = self.state.get_or_create(sid)
            sw.failure_count += 1
            return

        loc_key = self._loc_key(loc)
        sw = self.state.get_or_create(sid)
        sw.last_seen_ms = ts

        # Rolling windows per sensor: keep ~15 minutes of data (sufficient for given logic)
        if not hasattr(sw, "window"):
            sw.window = deque()
        # trim to 15 minutes
        fifteen = 15*60*1000
        while sw.window and ts - sw.window[0][0] > fifteen:
            sw.window.popleft()

        # Update latest per location/sensor_type
        try:
            vfloat = float(val) if val is not None else 0.0
        except Exception:
            return
        self.state.location_latest[loc_key][stype] = (ts, vfloat)

        # Per-type checks
        if stype == "temperature":
            self._check_temperature(sid, loc_key, ts, vfloat, sw.window)
        elif stype == "motion":
            self._check_motion(sid, loc_key, ts, vfloat)
        elif stype == "air_quality":
            # nothing single-sensor yet; correlation will handle
            pass
        elif stype == "humidity":
            pass
        elif stype == "noise_level":
            if vfloat > self.cfg["thresholds"]["noise_level"]["info_threshold_db"]:
                self._emit("INFO", sid, "noise_level", loc_key, f"Noise level high ({vfloat:.0f} dB)", ts, {"value": vfloat})

        # Cross-sensor correlation
        self._check_correlation(loc_key, ts)
