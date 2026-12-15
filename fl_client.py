"""Federated learning client = one 'site' of the network.

Each round:
  1. collect BATCH_PER_ROUND flows from its own partition of clean-flows (data stays here)
  2. start from the latest global model and train locally for LOCAL_EPOCHS
  3. send ONLY the model weights to model-updates
  4. wait for the new global model on global-model

Run 3 of them:  python fl_client.py --id 1   (then --id 2, --id 3)
"""
import argparse
import time

import numpy as np

from config import (BATCH_PER_ROUND, FEATURES, LOCAL_EPOCHS, ROUNDS, TOPIC_CLEAN,
                    TOPIC_GLOBAL, TOPIC_UPDATES)
from kafka_utils import assign_from_end, make_consumer, make_producer, read_json, to_json
from ml_utils import evaluate, local_train, new_model, predict_proba

ap = argparse.ArgumentParser()
ap.add_argument("--id", type=int, required=True)
ap.add_argument("--rounds", type=int, default=ROUNDS)
ap.add_argument("--batch", type=int, default=BATCH_PER_ROUND)
ap.add_argument("--epochs", type=int, default=LOCAL_EPOCHS)
ap.add_argument("--timeout", type=int, default=300, help="seconds to wait for a global model")
args = ap.parse_args()

# Same group for all clients -> Kafka gives each client its own partition (its local data)
data_c = make_consumer("fl-clients", "latest")
data_c.subscribe([TOPIC_CLEAN])
global_c = make_consumer(f"fl-client-{args.id}-global", auto_commit=False)
assign_from_end(global_c, TOPIC_GLOBAL)
producer = make_producer()
clf = new_model(seed=args.id)


def collect(n):
    X, y = [], []
    while len(y) < n:
        rec = read_json(data_c.poll(1.0))
        if rec is None:
            continue
        X.append([rec[f] for f in FEATURES])
        y.append(int(rec["label"]))
    return np.array(X, dtype=float), np.array(y)


def wait_global(r):
    deadline = time.time() + args.timeout
    while time.time() < deadline:
        # keep the data consumer alive so Kafka can rebalance partitions while we wait
        parts = data_c.assignment()
        if parts:
            data_c.pause(parts)
        data_c.poll(0)
        try:
            data_c.resume(data_c.assignment())
        except Exception:
            pass
        rec = read_json(global_c.poll(1.0))
        if rec is not None and rec["round"] == r:
            return rec
    print(f"[client {args.id}] no global model for round {r}, continuing with local model")
    return None


print(f"[client {args.id}] waiting for data on '{TOPIC_CLEAN}'...")
global_w = None
for r in range(args.rounds):
    X, y = collect(args.batch)
    local_train(clf, X, y, args.epochs, global_weights=global_w, first=(r == 0))
    weights = {"coef": clf.coef_.ravel().tolist(), "intercept": clf.intercept_.tolist()}
    m = evaluate(y, predict_proba(X, weights))
    print(f"[client {args.id}] round {r}: {len(y)} local flows ({y.mean():.0%} attacks) | local F1={m['f1']}")

    producer.produce(TOPIC_UPDATES, value=to_json(
        {"client": args.id, "round": r, "n": int(len(y)), **weights}))
    producer.flush()

    global_w = wait_global(r)

print(f"[client {args.id}] finished {args.rounds} rounds")
data_c.close()
global_c.close()
