"""Real-time detection: applies the latest global model to every clean flow (all sites)
and publishes the prediction (normal / attack family) to the 'detections' topic (read by the dashboard)."""
import argparse
import os
import time

import numpy as np

from config import CLASSES, FEATURES, TOPIC_CLEAN, TOPIC_DETECTIONS, TOPIC_GLOBAL
from kafka_utils import assign_from_start, make_consumer, make_producer, read_json, to_json
from ml_utils import predict_proba

ap = argparse.ArgumentParser()
args = ap.parse_args()

data_c = make_consumer("detector", "latest")
data_c.subscribe([TOPIC_CLEAN])
model_c = make_consumer("detector-model", auto_commit=False)
assign_from_start(model_c, TOPIC_GLOBAL)   # replay history -> ends on the newest model
producer = make_producer()

model, seen, tp, fp, fn, tn, last_print = None, 0, 0, 0, 0, 0, time.time()
correct_family = 0
print("Detector started (waits for the first global model)...")

while True:
    # pick up any newer global model
    while True:
        m = read_json(model_c.poll(0))
        if m is None:
            break
        if model is None or m["round"] != model["round"]:
            print(f"Using global model from round {m['round']}")
        model = m

    rec = read_json(data_c.poll(0.5))
    if rec is None or model is None:
        continue

    x = np.array([[rec[f] for f in FEATURES]], dtype=float)
    p = predict_proba(x, model)[0]
    k = int(p.argmax())
    pred, prob = int(k != 0), float(1.0 - p[0])          # alert = any family other than BENIGN
    label = int(rec["label"])
    correct_family += int(k == int(rec["cls"]))
    tp += pred and label; fp += pred and not label
    fn += (not pred) and label; tn += (not pred) and (not label)
    seen += 1

    producer.produce(TOPIC_DETECTIONS, value=to_json({
        "flow_id": rec["flow_id"], "ts": rec["ts"], "port": rec.get("port"),
        "attack": rec["attack"], "family": rec.get("family"), "site": rec.get("site"),
        "label": label, "pred": pred, "pred_family": CLASSES[k], "prob": round(prob, 4),
        "model_round": model["round"],
    }))
    producer.poll(0)

    if time.time() - last_print > 5:
        acc = (tp + tn) / seen
        print(f"{seen:,} flows | alerts={tp + fp:,} | attack/normal accuracy={acc:.3f} | "
              f"family accuracy={correct_family / seen:.3f} | TP={tp} FP={fp} FN={fn} TN={tn}")
        os.makedirs("metrics", exist_ok=True)
        with open("metrics/detector_stats.csv", "w") as f:   # latest live counts, used by the report figures
            f.write("seen,tp,fp,fn,tn,model_round,family_correct\n")
            f.write(f"{seen},{int(tp)},{int(fp)},{int(fn)},{int(tn)},{model['round']},{correct_family}\n")
        last_print = time.time()
