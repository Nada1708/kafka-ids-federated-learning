"""Centralised baseline: same model, same data volume, same number of rounds,
but ALL data in one place. Then compares with the federated run (metrics/comparison.png)."""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from config import BATCH_PER_ROUND, LOCAL_EPOCHS, NUM_CLIENTS, ROUNDS
from ml_utils import clean_transform, evaluate, local_train, new_model, predict_proba

X, y = clean_transform(pd.read_csv("data/stream.csv"))
X_test, y_test = clean_transform(pd.read_csv("data/test.csv"))
step = NUM_CLIENTS * BATCH_PER_ROUND

clf, rows = new_model(seed=0), []
for r in range(ROUNDS):
    Xb, yb = X[r * step:(r + 1) * step], y[r * step:(r + 1) * step]
    if len(yb) == 0:
        break
    local_train(clf, Xb, yb, LOCAL_EPOCHS, first=(r == 0))
    w = {"coef": clf.coef_.ravel(), "intercept": clf.intercept_}
    rows.append({"round": r, **evaluate(y_test, predict_proba(X_test, w))})
    print(f"round {r}: {rows[-1]}")

os.makedirs("metrics", exist_ok=True)
central = pd.DataFrame(rows)
central.to_csv("metrics/central_metrics.csv", index=False)

if os.path.exists("metrics/fl_metrics.csv"):
    fl = pd.read_csv("metrics/fl_metrics.csv")
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    for ax, metric in zip(axes, ["accuracy", "f1"]):
        ax.plot(central["round"], central[metric], marker="o", label="Centralised")
        ax.plot(fl["round"], fl[metric], marker="s", label="Federated (3 clients)")
        ax.set_title(metric.upper()); ax.set_xlabel("Round"); ax.grid(alpha=.3); ax.legend()
    fig.tight_layout()
    fig.savefig("metrics/comparison.png", dpi=150)
    last = pd.DataFrame({"Centralised": central.iloc[-1], "Federated": fl.iloc[-1]}).loc[
        ["accuracy", "precision", "recall", "f1"]]
    print("\nFinal comparison:\n", last.to_string())
    print("Plot saved to metrics/comparison.png")
else:
    print("Run the federated training first to get the comparison plot.")
