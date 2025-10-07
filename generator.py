\
import time, random, math, json
from typing import Dict, Any, Iterable
import itertools

def _location_key(floor: int, room_name: str) -> str:
    return f"floor={floor}|room={room_name}"

def random_room_name(i: int) -> str:
    names = ["conference_a","conference_b","lobby","office_a","office_b","office_c","hallway","storage","cafeteria"]
    return names[i % len(names)] + f"_{i//len(names)}"

def make_sensors(num_floors: int, rooms_per_floor: int, sensors_per_room: Dict[str, bool]):
    sensors = []
    for f in range(1, num_floors+1):
        for r in range(rooms_per_floor):
            room = random_room_name(r)
            loc = {"floor": f, "room": room}
            base = f"{room}_f{f:02d}"
            if sensors_per_room.get("temperature", True):
                sensors.append({"sensor_id": f"temp_{base}", "sensor_type": "temperature", "location": loc})
            if sensors_per_room.get("humidity", True):
                sensors.append({"sensor_id": f"hum_{base}", "sensor_type": "humidity", "location": loc})
            if sensors_per_room.get("motion", True):
                sensors.append({"sensor_id": f"mot_{base}", "sensor_type": "motion", "location": loc})
            if sensors_per_room.get("air_quality", True):
                sensors.append({"sensor_id": f"air_{base}", "sensor_type": "air_quality", "location": loc})
            if sensors_per_room.get("noise_level", True):
                sensors.append({"sensor_id": f"noi_{base}", "sensor_type": "noise_level", "location": loc})
    return sensors

def generate_events(config: Dict[str, Any]) -> Iterable[str]:
    random.seed(42)
    cfg = config["generator"]
    sensors = make_sensors(cfg["num_floors"], cfg["rooms_per_floor"], cfg["sensors_per_room"])
    rate = cfg["base_rate_events_per_sec"]
    period = 1.0 / rate if rate > 0 else 0.0
    end_time = time.time() + cfg.get("duration_sec", 10)

    # per-sensor base values
    base_vals = {}
    failures = set()

    def base_for_type(stype):
        if stype == "temperature": return random.uniform(20, 24)
        if stype == "humidity": return random.uniform(40, 55)
        if stype == "motion": return 0.0  # 0/1
        if stype == "air_quality": return random.uniform(60, 90)
        if stype == "noise_level": return random.uniform(45, 60)
        return 0.0

    for s in sensors:
        base_vals[s["sensor_id"]] = base_for_type(s["sensor_type"])

    i = 0
    while time.time() < end_time:
        s = sensors[i % len(sensors)]
        sid = s["sensor_id"]
        stype = s["sensor_type"]
        loc = s["location"]

      
        if random.random() < config["generator"]["failure_probability"]:
            if sid in failures:
                failures.remove(sid)  # reconnect
            else:
                failures.add(sid)     # disconnect

        if sid in failures:
            # drop event (simulate disconnection) ~ also emit a heartbeat once in a while
            if random.random() < 0.02:
             
                yield json.dumps({"sensor_id": sid, "sensor_type": stype, "value": None, "timestamp": int(time.time()*1000), "location": loc})
            time.sleep(period)
            i += 1
            continue


        val = base_vals[sid]
        now = int(time.time()*1000)

   
        if stype == "temperature":
            val += random.uniform(-0.05, 0.05) + math.sin(time.time()/300.0) * 0.03
   
            if random.random() < config["generator"]["spike_probability"]:
                val += random.choice([6.0, -6.5])
        elif stype == "humidity":
            val += random.uniform(-0.1, 0.1)
        elif stype == "motion":
            # business hours more motion
            local_hour = int(time.localtime().tm_hour)
            prob = 0.6 if 9 <= local_hour < 17 else 0.1
            val = 1.0 if random.random() < prob else 0.0
        elif stype == "air_quality":
            val += random.uniform(-0.2, 0.2)
            if random.random() < config["generator"]["spike_probability"]:
                val += random.choice([50, 80, -40])  # drop or rise
        elif stype == "noise_level":
            val += random.uniform(-0.5, 0.5)

        base_vals[sid] = val

        evt = {
            "sensor_id": sid,
            "sensor_type": stype,
            "value": round(val, 2) if stype != "motion" else int(val),
            "timestamp": now,
            "location": loc
        }

        # Occasionally emit malformed or missing fields
        if random.random() < 0.001:
            evt.pop("value", None)

        yield json.dumps(evt)
        time.sleep(period)
        i += 1
