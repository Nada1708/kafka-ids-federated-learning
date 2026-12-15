"""Replays data/stream.csv into Kafka as a live stream of network flows."""
import argparse
import time

import pandas as pd

from config import TOPIC_RAW
from kafka_utils import make_producer, to_json

ap = argparse.ArgumentParser()
ap.add_argument("--file", default="data/stream.csv")
ap.add_argument("--rate", type=int, default=300, help="flows per second")
ap.add_argument("--loop", action="store_true", help="start again at the end of the file")
args = ap.parse_args()

records = pd.read_csv(args.file).to_dict("records")
producer = make_producer()
print(f"Sending {len(records):,} flows to '{TOPIC_RAW}' at {args.rate}/s  (Ctrl+C to stop)")

flow_id, start = 0, time.time()
try:
    while True:
        for rec in records:
            rec = dict(rec, flow_id=flow_id, ts=time.time())
            producer.produce(TOPIC_RAW, key=str(flow_id), value=to_json(rec))
            flow_id += 1
            if flow_id % args.rate == 0:
                producer.poll(0)
                # keep the target rate
                delay = flow_id / args.rate - (time.time() - start)
                if delay > 0:
                    time.sleep(delay)
            if flow_id % 5000 == 0:
                print(f"{flow_id:,} flows sent")
        if not args.loop:
            break
except KeyboardInterrupt:
    pass
producer.flush()
print(f"Done: {flow_id:,} flows sent")
