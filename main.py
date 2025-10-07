\
import argparse, time, yaml, sys
from typing import Optional
from generator import generate_events
from processor import StreamProcessor

def run(config_path: str, simulate: bool = True, source_file: Optional[str] = None, duration: Optional[int] = None):
    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    proc = StreamProcessor(config)
    proc.restore()
    proc.start()

    try:
        if simulate:
            gen = generate_events(config)
            start = time.time()
            n = 0
            for line in gen:
                proc.process_event_json(line)
                n += 1
                if duration and (time.time() - start) >= duration:
                    break
            elapsed = time.time() - start
            print(f"[RUN] processed {n} events in {elapsed:.2f}s ({n/elapsed:.0f} ev/s)")
        else:
            # read from file line-by-line
            if not source_file:
                print("Reading from STDIN... Ctrl+C to stop.")
                for line in sys.stdin:
                    proc.process_event_json(line)
            else:
                with open(source_file, "r") as f:
                    for line in f:
                        proc.process_event_json(line)
    except KeyboardInterrupt:
        pass
    finally:
        proc.stop()

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument("--simulate", action="store_true")
    ap.add_argument("--file")
    ap.add_argument("--duration", type=int, help="When simulating, number of seconds to run")
    args = ap.parse_args()
    run(args.config, simulate=args.simulate, source_file=args.file, duration=args.duration)
