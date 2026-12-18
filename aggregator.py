"""FL server: waits for every client's update, checks each update for anomalies, aggregates them
(FedAvg or a robust rule), publishes the global model and evaluates it on the held-out test set.

    python aggregator.py                    # FedAvg
    python aggregator.py --rule median      # robust to one poisoned client out of three
    python aggregator.py --rule fltrust     # trust score from a small trusted set kept by the server
    python aggregator.py --rule fedavg --exclude-flagged   # FedAvg without the flagged clients

Outputs: metrics/fl_metrics.csv (one line per round), metrics/fl_security.csv (score of every update),
models/global_model.json
"""
import argparse
import csv
import json
import os
import time
from collections import defaultdict

import pandas as pd

from config import AGG_RULE, LEARNING_RATE, LOCAL_EPOCHS, NUM_CLIENTS, ROUNDS, TOPIC_GLOBAL, TOPIC_UPDATES
from kafka_utils import assign_from_end, make_consumer, make_producer, read_json, to_json
from ml_utils import (aggregate, clean_transform, evaluate, flag_clients, init_weights, local_train, predict_proba,
                      to_lists)

ap = argparse.ArgumentParser()
ap.add_argument("--clients", type=int, default=NUM_CLIENTS)
ap.add_argument("--rounds", type=int, default=ROUNDS)
ap.add_argument("--rule", choices=["fedavg", "median", "trimmed", "krum", "fltrust"], default=AGG_RULE)
ap.add_argument("--flag", type=float, default=3.0, help="suspicion score above which a client is flagged")
ap.add_argument("--exclude-flagged", action="store_true", help="leave flagged clients out of the aggregation")
args = ap.parse_args()

X_test, y_test = clean_transform(pd.read_csv("data/test.csv"))
root = None
if os.path.exists("data/root.csv"):          # small trusted set kept by the server (v2 ETL)
    root = clean_transform(pd.read_csv("data/root.csv"))
elif args.rule == "fltrust":
    raise SystemExit("FLTrust needs data/root.csv (run prepare_data.py v2)")
os.makedirs("metrics", exist_ok=True)
os.makedirs("models", exist_ok=True)
metrics_path, sec_path = "metrics/fl_metrics.csv", "metrics/fl_security.csv"
with open(metrics_path, "w", newline="") as f:
    csv.writer(f).writerow(["round", "accuracy", "precision", "recall", "f1", "fpr", "macro_f1",
                            "samples", "time_s", "rule", "flagged"])
with open(sec_path, "w", newline="") as f:
    csv.writer(f).writerow(["round", "client", "score", "root_attack_recall", "flagged"])

consumer = make_consumer("aggregator", auto_commit=False)
assign_from_end(consumer, TOPIC_UPDATES)
producer = make_producer()
pending = defaultdict(dict)
done, total_samples, t0, global_w = 0, 0, None, init_weights()
print(f"Aggregator ready: {args.clients} clients x {args.rounds} rounds | rule={args.rule}"
      f"{' + exclude flagged' if args.exclude_flagged else ''}")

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

    updates = sorted(pending.pop(r).values(), key=lambda u: u["client"])
    # 1. anomaly check of every update (distance to the median change)
    flags, scores, val = flag_clients(updates, global_w, root, dist_thr=args.flag)
    flagged = [u["client"] for u, fl in zip(updates, flags) if fl]
    with open(sec_path, "a", newline="") as f:
        for i, u in enumerate(updates):
            csv.writer(f).writerow([r, u["client"], round(float(scores[i]), 3),
                                    "" if val is None else round(float(val[i]), 3), int(flags[i])])
    print("    checks: " + " | ".join(
        f"client {u['client']}: distance={scores[i]:.2f}" + ("" if val is None else f", detects {val[i]:.0%} of trusted attacks")
        for i, u in enumerate(updates)) + (f"  -> FLAGGED {flagged}" if flagged else ""))

    # 2. aggregation
    kept = [u for u in updates if not (args.exclude_flagged and u["client"] in flagged)] or updates
    server_w = (local_train(global_w, *root, LOCAL_EPOCHS, lr=LEARNING_RATE, seed=r)
                if args.rule == "fltrust" else None)
    prev_w = global_w
    global_w, info = aggregate(kept, args.rule, global_w=prev_w, server_w=server_w)
    if "trust" in info:
        print("    FLTrust trust: " + " | ".join(f"client {u['client']}={t}" for u, t in zip(kept, info["trust"])))
    producer.produce(TOPIC_GLOBAL, value=to_json({"round": r, **to_lists(global_w)}))
    producer.flush()

    total_samples += sum(u["n"] for u in updates)
    m = evaluate(y_test, predict_proba(X_test, global_w))
    elapsed = round(time.time() - t0, 1)
    with open(metrics_path, "a", newline="") as f:
        csv.writer(f).writerow([r, m["accuracy"], m["precision"], m["recall"], m["f1"], m["fpr"], m["macro_f1"],
                                total_samples, elapsed, args.rule, " ".join(map(str, flagged))])
    with open("models/global_model.json", "w") as f:
        json.dump({"round": r, **to_lists(global_w)}, f)
    print(f"ROUND {r} [{args.rule}]: test accuracy={m['accuracy']} macro-F1={m['macro_f1']} | "
          f"attacks detected={m['recall']} false alarms={m['fpr']}")
    print("    recall per family: " + ", ".join(f"{k}={v}" for k, v in m["per_class_recall"].items()))
    done += 1

print("Training finished. Metrics in", metrics_path, "and", sec_path)
