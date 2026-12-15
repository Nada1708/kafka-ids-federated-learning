"""FL server: waits for every client's update, does FedAvg, publishes the global model,
and evaluates it on the held-out test set (metrics/fl_metrics.csv)."""
import argparse
import csv
import json
import os
import time
from collections import defaultdict

import pandas as pd

from config import NUM_CLIENTS, ROUNDS, TOPIC_GLOBAL, TOPIC_UPDATES
from kafka_utils import assign_from_end, make_consumer, make_producer, read_json, to_json
from ml_utils import clean_transform, evaluate, fedavg, predict_proba

ap = argparse.ArgumentParser()
ap.add_argument("--clients", type=int, default=NUM_CLIENTS)
ap.add_argument("--rounds", type=int, default=ROUNDS)
args = ap.parse_args()

X_test, y_test = clean_transform(pd.read_csv("data/test.csv"))
os.makedirs("metrics", exist_ok=True)
os.makedirs("models", exist_ok=True)
metrics_path = "metrics/fl_metrics.csv"
with open(metrics_path, "w", newline="") as f:
    csv.writer(f).writerow(["round", "accuracy", "precision", "recall", "f1", "samples", "time_s"])

consumer = make_consumer("aggregator", auto_commit=False)
assign_from_end(consumer, TOPIC_UPDATES)
producer = make_producer()
pending = defaultdict(dict)
done, total_samples, t0 = 0, 0, None
print(f"Aggregator ready: waiting for {args.clients} clients x {args.rounds} rounds")

while done < args.rounds:
    upd = read_json(consumer.poll(1.0))
    if upd is None:
        continue
    t0 = t0 or time.time()
    r = upd["round"]
    pending[r][upd["client"]] = upd
    print(f"  update from client {upd['client']} for round {r} ({len(pending[r])}/{args.clients})")
    if len(pending[r]) < args.clients:
        continue

    updates = list(pending.pop(r).values())
    global_w = fedavg(updates)
    producer.produce(TOPIC_GLOBAL, value=to_json({"round": r, **global_w}))
    producer.flush()

    total_samples += sum(u["n"] for u in updates)
    m = evaluate(y_test, predict_proba(X_test, global_w))
    elapsed = round(time.time() - t0, 1)
    with open(metrics_path, "a", newline="") as f:
        csv.writer(f).writerow([r, m["accuracy"], m["precision"], m["recall"], m["f1"], total_samples, elapsed])
    with open("models/global_model.json", "w") as f:
        json.dump({"round": r, **global_w}, f)
    print(f"ROUND {r}: global model published | test acc={m['accuracy']} "
          f"precision={m['precision']} recall={m['recall']} F1={m['f1']}")
    done += 1

print("Training finished. Metrics in", metrics_path)
