\
# A minimal benchmark: generate N events as fast as possible and feed processor
import yaml, time, json, random
from processor import StreamProcessor

def synthetic_event(i, floor=3, room="conference_a"):
    stypes = ["temperature", "humidity", "motion", "air_quality", "noise_level"]
    stype = stypes[i % len(stypes)]
    val = {
        "temperature": 22.0 + (i % 10)*0.01,
        "humidity": 50.0 + (i % 10)*0.05,
        "motion": 1 if (i % 7==0) else 0,
        "air_quality": 80.0 + (i % 10)*0.5,
        "noise_level": 55.0 + (i % 12)*0.3,
    }[stype]
    return json.dumps({
        "sensor_id": f"{stype[:3]}_{room}_f{floor:02d}",
        "sensor_type": stype,
        "value": val,
        "timestamp": int(time.time()*1000),
        "location": {"floor": floor, "room": room}
    })

def run(n=200_000):
    with open("config.yaml","r") as f:
        cfg = yaml.safe_load(f)
    proc = StreamProcessor(cfg)
    proc.restore()
    proc.start()
    t0 = time.time()
    for i in range(n):
        proc.process_event_json(synthetic_event(i))
    t1 = time.time()
    proc.stop()
    elapsed = t1 - t0
    evps = n/elapsed if elapsed>0 else float("inf")
    print(f"Processed {n} events in {elapsed:.2f}s => {evps:.0f} ev/s")

if __name__=="__main__":
    run()
