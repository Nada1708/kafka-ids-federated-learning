"""Offline test bench for the federated learning part (no Kafka needed, runs in ~1-2 min).

It replays the same data, the same sites and the same rounds as the live system, so that every
configuration can be compared on equal terms:

  E1 - heterogeneity : centralised vs FedAvg (IID) vs FedAvg (non-IID) vs FedProx (non-IID)
  E2 - security      : one malicious site (none / labelflip / boost)
                       x aggregation (fedavg / median / krum / fedavg excluding flagged clients)

    python fl_experiments.py            ->  metrics/exp_*.csv  +  report/figures/exp_*.png
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from config import BATCH_PER_ROUND, CLASSES, FEDRS_ALPHA, LEARNING_RATE, LOCAL_EPOCHS, NUM_CLIENTS, ROUNDS
from ml_utils import (aggregate, clean_transform, evaluate, flag_clients, init_weights, local_train,
                      poison_labels, poison_update, predict_proba)

OUT_M, OUT_F = "metrics", "report/figures"
os.makedirs(OUT_M, exist_ok=True); os.makedirs(OUT_F, exist_ok=True)
plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False,
                     "figure.dpi": 150, "savefig.bbox": "tight"})
COLORS = ["#1f4e8c", "#e6781e", "#2e8b57", "#c0392b", "#7f8c8d", "#8e44ad"]

stream = pd.read_csv("data/stream.csv")
X_all, y_all = clean_transform(stream)
X_test, y_test = clean_transform(pd.read_csv("data/test.csv"))
X_root, y_root = clean_transform(pd.read_csv("data/root.csv"))


def site_columns():
    """Site of every valid row (clean_transform drops invalid rows, we drop them here too)."""
    from config import FEATURES, MAX_ABS
    Xr = stream[FEATURES].apply(pd.to_numeric, errors="coerce").astype(float)
    ok = (np.isfinite(Xr) & (Xr.abs() < MAX_ABS)).all(axis=1).values
    sites = {}
    for split in ("iid", "noniid"):
        col = f"site_{split}"
        sites[split] = stream[col].values[ok] if col in stream.columns else np.arange(ok.sum()) % NUM_CLIENTS
    return sites


SITES = site_columns()


def batches(split, n_clients):
    """For each client, the indices of its flows, in stream order."""
    return [np.where(SITES[split] == k)[0] for k in range(n_clients)]


def run_fl(split="noniid", rule="fedavg", mu=0.0, restrict=False, alpha=FEDRS_ALPHA, malicious=None, mode="none",
           exclude_flagged=False, use_root=False,
           rounds=ROUNDS, batch=BATCH_PER_ROUND, n_clients=NUM_CLIENTS, flag=3.0):
    idx = batches(split, n_clients)
    g = init_weights()
    rows, sec = [], []
    for r in range(rounds):
        updates = []
        for k in range(n_clients):
            take = idx[k][(r * batch) % max(len(idx[k]) - batch, 1):][:batch]
            X, y = X_all[take], y_all[take]
            bad = (k == malicious)
            yt = poison_labels(y, mode) if bad else y
            w = local_train(g, X, yt, LOCAL_EPOCHS, lr=LEARNING_RATE, mu=mu, seed=k * 100 + r,
                            restrict=restrict and not bad, alpha=alpha)
            if bad:
                w = poison_update(w, g, mode)
            updates.append({"client": k + 1, "n": len(y), **w})
        flags, scores, val = flag_clients(updates, g, (X_root, y_root) if use_root else None, dist_thr=flag)
        flagged = [u["client"] for u, fl in zip(updates, flags) if fl]
        for i, u in enumerate(updates):
            sec.append({"round": r, "client": u["client"], "score": float(scores[i]), "flagged": int(flags[i]),
                        "root_recall": None if val is None else float(val[i])})
        kept = [u for u in updates if not (exclude_flagged and u["client"] in flagged)] or updates
        server_w = local_train(g, X_root, y_root, LOCAL_EPOCHS, lr=LEARNING_RATE, seed=r) if rule == "fltrust" else None
        g, _ = aggregate(kept, rule, global_w=g, server_w=server_w)
        m = evaluate(y_test, predict_proba(X_test, g))
        rows.append({"round": r, **{k: v for k, v in m.items() if k != "per_class_recall"},
                     **{f"recall_{c}": v for c, v in m["per_class_recall"].items()}})
    return pd.DataFrame(rows), pd.DataFrame(sec)


def run_central(rounds=ROUNDS, batch=BATCH_PER_ROUND, n_clients=NUM_CLIENTS):
    g, rows, step = init_weights(), [], batch * n_clients
    for r in range(rounds):
        s = (r * step) % max(len(y_all) - step, 1)
        g = local_train(g, X_all[s:s + step], y_all[s:s + step], LOCAL_EPOCHS, lr=LEARNING_RATE, seed=r)
        m = evaluate(y_test, predict_proba(X_test, g))
        rows.append({"round": r, **{k: v for k, v in m.items() if k != "per_class_recall"},
                     **{f"recall_{c}": v for c, v in m["per_class_recall"].items()}})
    return pd.DataFrame(rows)


present = [c for c in CLASSES if f"recall_{c}" in run_central(rounds=1).columns]
print("Families in the test set:", present)

# ------------------------------------------------------------------ E1 heterogeneity
print("\nE1 - heterogeneity")
e1 = {"Centralisé": run_central(),
      "FedAvg IID": run_fl("iid")[0],
      "FedAvg non-IID": run_fl("noniid")[0]}
best_mu, best = None, -1
for mu in (0.01, 0.1, 1.0):
    d = run_fl("noniid", mu=mu)[0]
    score = d["macro_f1"].tail(3).mean()
    print(f"  FedProx mu={mu}: macro-F1 (3 last rounds) = {score:.4f}")
    if score > best:
        best_mu, best, best_df = mu, score, d
e1[f"FedProx non-IID (mu={best_mu})"] = best_df
best_a, best = None, -1
for a in (0.0, 0.25, 0.5, 0.75):
    d = run_fl("noniid", restrict=True, alpha=a)[0]
    score = d["macro_f1"].tail(3).mean()
    print(f"  FedRS alpha={a}: macro-F1 (3 last rounds) = {score:.4f}")
    if score > best:
        best_a, best, best_rs = a, score, d
e1[f"FedRS non-IID (alpha={best_a})"] = best_rs

tab1 = []
for name, d in e1.items():
    last = d.iloc[-1]
    tab1.append({"config": name, "accuracy": last["accuracy"], "macro_f1": last["macro_f1"],
                 "attack_recall": last["recall"], "fpr": last["fpr"],
                 **{f"recall_{c}": last.get(f"recall_{c}") for c in present}})
    d.assign(config=name).to_csv(f"{OUT_M}/exp_e1_{name.split()[0].lower()}_{len(tab1)}.csv", index=False)
tab1 = pd.DataFrame(tab1)
tab1.to_csv(f"{OUT_M}/exp_e1_summary.csv", index=False)
print(tab1.to_string(index=False))

fig, axes = plt.subplots(1, 2, figsize=(12, 4.2))
for (name, d), col in zip(e1.items(), COLORS):
    axes[0].plot(d["round"], d["macro_f1"], marker="o", ms=3, color=col, label=name)
    axes[1].plot(d["round"], d["recall"], marker="o", ms=3, color=col, label=name)
axes[0].set_title("Macro-F1 (toutes les familles)"); axes[1].set_title("Attaques détectées (rappel)")
for ax in axes:
    ax.set_xlabel("Round"); ax.grid(alpha=.3)
axes[0].legend(fontsize=9)
fig.savefig(f"{OUT_F}/exp_e1_heterogeneite.png"); plt.close(fig)

fig, ax = plt.subplots(figsize=(12, 4))
wbar = 0.8 / len(tab1)
for i, (row, col) in enumerate(zip(tab1.itertuples(index=False), COLORS)):
    vals = [getattr(row, f"recall_{c}") or 0 for c in present]
    ax.bar(np.arange(len(present)) + i * wbar, vals, wbar, color=col, label=row.config)
ax.set_xticks(np.arange(len(present)) + wbar * (len(tab1) - 1) / 2); ax.set_xticklabels(present)
ax.set_ylim(0, 1.05); ax.set_ylabel("Rappel"); ax.set_title("Rappel par famille (dernier round)")
ax.legend(fontsize=8, ncol=2); ax.grid(axis="y", alpha=.3)
fig.savefig(f"{OUT_F}/exp_e1_par_famille.png"); plt.close(fig)

# ------------------------------------------------------------------ E2 security
print("\nE2 - security (client 3 malicious)")
split2 = "noniid"   # live configuration: non-IID sites + FedRS

defenses = [("FedAvg", "fedavg", False, False), ("Médiane", "median", False, False), ("Krum", "krum", False, False),
            ("FLTrust", "fltrust", False, False), ("Exclusion (distance)", "fedavg", True, False),
            ("Exclusion (distance + validation)", "fedavg", True, True)]
tab2, curves, sec_boost, sec_flip = [], {}, None, None
for mode in ("none", "labelflip", "boost"):
    for dname, rule, excl, use_root in defenses:
        d, sec = run_fl(split2, rule=rule, restrict=True, alpha=best_a, malicious=2 if mode != "none" else None,
                        mode=mode, exclude_flagged=excl, use_root=use_root)
        last = d.tail(3).mean(numeric_only=True)
        flagged_bad = sec[(sec.client == 3)]["flagged"].mean() if mode != "none" else np.nan
        flagged_good = sec[(sec.client != 3)]["flagged"].mean()
        tab2.append({"attack": mode, "defense": dname, "accuracy": round(last["accuracy"], 4),
                     "macro_f1": round(last["macro_f1"], 4), "attack_recall": round(last["recall"], 4),
                     "fpr": round(last["fpr"], 4),
                     "malicious_flagged": None if np.isnan(flagged_bad) else round(flagged_bad, 2),
                     "honest_flagged": round(flagged_good, 2)})
        curves[(mode, dname)] = d
        if mode == "labelflip" and use_root:
            sec_flip = sec
        if mode == "boost" and excl and not use_root:     # distance check only, with exclusion
            sec_boost = sec
        print(f"  {mode:9s} | {dname:32s} | macro-F1={last['macro_f1']:.4f} attack recall={last['recall']:.4f}")
tab2 = pd.DataFrame(tab2)
tab2.to_csv(f"{OUT_M}/exp_e2_security.csv", index=False)
print(tab2.to_string(index=False))

fig, axes = plt.subplots(1, 3, figsize=(16, 4.4), sharey=True)
for ax, mode, title in zip(axes, ("none", "labelflip", "boost"),
                           ("Aucune attaque", "Label flipping (site 3)", "Label flipping ×10 (site 3)")):
    for (dname, _, _, _), col in zip(defenses, COLORS):
        d = curves[(mode, dname)]
        ax.plot(d["round"], d["recall"], marker="o", ms=3, color=col, label=dname)
    ax.set_title(title); ax.set_xlabel("Round"); ax.grid(alpha=.3); ax.set_ylim(0, 1.02)
axes[0].set_ylabel("Attaques détectées (rappel)"); axes[0].legend(fontsize=8)
fig.savefig(f"{OUT_F}/exp_e2_securite.png"); plt.close(fig)

if sec_boost is not None:
    fig, ax = plt.subplots(figsize=(8, 3.8))
    for (c, g), col in zip(sec_boost.groupby("client"), COLORS):
        ax.plot(g["round"], g["score"], marker="o", ms=3, color=col,
                label=f"Client {c}" + (" (malveillant)" if c == 3 else ""))
    ax.axhline(3, color="#c0392b", ls="--", lw=1); ax.text(0, 3.2, "seuil d'alerte = 3", color="#c0392b", fontsize=9)
    ax.set_yscale("log"); ax.set_xlabel("Round"); ax.set_ylabel("Score de suspicion")
    ax.set_title("Contrôle par distance : client malveillant (attaque ×10)"); ax.legend(fontsize=9); ax.grid(alpha=.3)
    fig.savefig(f"{OUT_F}/exp_e2_suspicion.png"); plt.close(fig)

if sec_flip is not None:
    fig, ax = plt.subplots(figsize=(8, 3.8))
    for (c, g), col in zip(sec_flip.groupby("client"), COLORS):
        ax.plot(g["round"], g["root_recall"], marker="o", ms=3, color=col,
                label=f"Client {c}" + (" (malveillant)" if c == 3 else ""))
    ax.set_ylim(-0.02, 1.02); ax.set_xlabel("Round"); ax.set_ylabel("Attaques détectées (jeu de confiance)")
    ax.set_title("Contrôle par validation : label flipping discret"); ax.legend(fontsize=9); ax.grid(alpha=.3)
    fig.savefig(f"{OUT_F}/exp_e2_validation.png"); plt.close(fig)

print("\nDone: metrics/exp_*.csv and report/figures/exp_*.png")
