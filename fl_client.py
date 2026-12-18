"""Federated learning client = one 'site' of the network.

Each round:
  1. collect BATCH_PER_ROUND flows from ITS OWN partition of clean-flows (data stays here)
  2. start from the latest global model and train locally (FedAvg, or FedProx with --mu)
  3. send ONLY the model weights to model-updates
  4. wait for the new global model on global-model

Run 3 of them:  python fl_client.py --id 1   (then --id 2, --id 3)
Malicious site (security experiments):  python fl_client.py --id 3 --malicious boost
  labelflip : relabels every attack as normal before training
  boost     : labelflip + multiplies its change by 10 (model replacement)
"""
import argparse
import time

import numpy as np
from confluent_kafka import TopicPartition

from config import (BATCH_PER_ROUND, CLASSES, FEATURES, FEDPROX_MU, FEDRS_ALPHA, LEARNING_RATE, LOCAL_EPOCHS, RESTRICT_SOFTMAX, ROUNDS,
                    TOPIC_CLEAN, TOPIC_GLOBAL, TOPIC_UPDATES)
from kafka_utils import assign_from_end, make_consumer, make_producer, read_json, to_json
from ml_utils import (evaluate, init_weights, local_train, poison_labels, poison_update, predict_proba,
                      to_lists)

ap = argparse.ArgumentParser()
ap.add_argument("--id", type=int, required=True)
ap.add_argument("--rounds", type=int, default=ROUNDS)
ap.add_argument("--batch", type=int, default=BATCH_PER_ROUND)
ap.add_argument("--epochs", type=int, default=LOCAL_EPOCHS)
ap.add_argument("--mu", type=float, default=FEDPROX_MU, help="FedProx proximal term (0 = FedAvg)")
ap.add_argument("--no-restrict", action="store_true", help="plain softmax instead of FedRS")
ap.add_argument("--malicious", choices=["none", "labelflip", "boost"], default="none")
ap.add_argument("--timeout", type=int, default=300, help="seconds to wait for a global model")
args = ap.parse_args()

# The client reads exactly its own partition (site k = partition k-1): no rebalancing, no sharing
data_c = make_consumer(f"fl-client-{args.id}-data", auto_commit=False)
_, high = data_c.get_watermark_offsets(TopicPartition(TOPIC_CLEAN, args.id - 1), timeout=10)
data_c.assign([TopicPartition(TOPIC_CLEAN, args.id - 1, high)])
global_c = make_consumer(f"fl-client-{args.id}-global", auto_commit=False)
assign_from_end(global_c, TOPIC_GLOBAL)
producer = make_producer()
restrict = RESTRICT_SOFTMAX and not args.no_restrict and args.malicious == "none"   # an attacker runs its own code
tag = f"[client {args.id}{' MALICIOUS:' + args.malicious if args.malicious != 'none' else ''}]"


def collect(n):
    X, y = [], []
    while len(y) < n:
        rec = read_json(data_c.poll(1.0))
        if rec is None:
            continue
        X.append([rec[f] for f in FEATURES])
        y.append(int(rec["cls"]))
    return np.array(X, dtype=float), np.array(y)


def wait_global(r):
    deadline = time.time() + args.timeout
    while time.time() < deadline:
        rec = read_json(global_c.poll(1.0))
        if rec is not None and rec["round"] == r:
            return rec
    print(f"{tag} no global model for round {r}, continuing with local model")
    return None


print(f"{tag} reading partition {args.id - 1} of '{TOPIC_CLEAN}' "
      f"(mu={args.mu}, FedRS={restrict})...")
global_w = init_weights()
for r in range(args.rounds):
    X, y = collect(args.batch)
    fams = ", ".join(f"{CLASSES[k]}:{c}" for k, c in enumerate(np.bincount(y, minlength=len(CLASSES))) if c)
    y_train = poison_labels(y, args.malicious)
    local_w = local_train(global_w, X, y_train, args.epochs, lr=LEARNING_RATE, mu=args.mu, seed=args.id * 100 + r,
                          restrict=restrict, alpha=FEDRS_ALPHA)
    m = evaluate(y, predict_proba(X, local_w))
    sent = poison_update(local_w, global_w, args.malicious)
    print(f"{tag} round {r}: {len(y)} local flows [{fams}] | local macro-F1={m['macro_f1']} attack recall={m['recall']}")

    producer.produce(TOPIC_UPDATES, value=to_json(
        {"client": args.id, "round": r, "n": int(len(y)), **to_lists(sent)}))
    producer.flush()

    new = wait_global(r)
    if new is not None:
        global_w = new
    else:
        global_w = local_w

print(f"{tag} finished {args.rounds} rounds")
data_c.close()
global_c.close()
