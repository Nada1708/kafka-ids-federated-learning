"""ML helpers shared by the FL clients, the aggregator, the detector, the baseline and the experiments.

v2: multi-class softmax regression written in NumPy, so that we control every step of training:
  - FedProx (proximal term mu/2 * ||w - w_global||^2) for non-IID sites,
  - robust aggregation rules (median, trimmed mean, Krum) against poisoned clients,
  - poisoning attacks (label flipping, boosted model replacement) to test them.
Weights travel over Kafka as {"coef": K x d list, "intercept": K list}.
"""
import numpy as np
import pandas as pd

from config import CLASSES, FAMILY_OF, FEATURES, LOG_BOUNDS, MAX_ABS

K = len(CLASSES)
D = len(FEATURES)
BENIGN = 0


# ---------------------------------------------------------------- data
def family(label: str):
    """Raw CIC-IDS2017 label -> attack family (None = dropped)."""
    label = str(label).strip()
    if label.startswith("Web Attack"):          # labels contain an odd dash character
        return "WebAttack"
    return FAMILY_OF.get(label)


def class_index(families):
    idx = {c: i for i, c in enumerate(CLASSES)}
    return np.array([idx[f] for f in families], dtype=int)


def clean_transform(df: pd.DataFrame):
    """Same cleaning + normalisation as the Spark job, in pandas (test set, baseline, experiments).
    Returns X (n x D) and the class index y (0 = BENIGN)."""
    X = df[FEATURES].apply(pd.to_numeric, errors="coerce").astype(float)
    mask = (np.isfinite(X) & (X.abs() < MAX_ABS)).all(axis=1)
    bounds = np.array([LOG_BOUNDS[f] for f in FEATURES])
    X = np.minimum(np.log1p(X[mask].clip(lower=0)) / bounds, 1.0)
    if "cls" in df.columns:
        y = df.loc[mask, "cls"].astype(int).values
    else:                                        # v1 files: only the raw label
        y = class_index(df.loc[mask, "attack"].map(family).fillna("BENIGN"))
    return X.values, y


# ---------------------------------------------------------------- model
def init_weights():
    return {"coef": np.zeros((K, D)), "intercept": np.zeros(K)}


def as_arrays(w):
    return {"coef": np.asarray(w["coef"], dtype=float).reshape(K, D),
            "intercept": np.asarray(w["intercept"], dtype=float).reshape(K)}


def to_lists(w):
    return {"coef": np.asarray(w["coef"]).tolist(), "intercept": np.asarray(w["intercept"]).tolist()}


def predict_proba(X, w):
    w = as_arrays(w)
    z = np.asarray(X, dtype=float) @ w["coef"].T + w["intercept"]
    z -= z.max(axis=1, keepdims=True)
    e = np.exp(z)
    return e / e.sum(axis=1, keepdims=True)


def predict(X, w):
    return predict_proba(X, w).argmax(axis=1)


def local_train(global_w, X, y, epochs, lr=2.0, mu=0.0, l2=1e-4, batch=128, seed=0, restrict=False, alpha=0.5):
    """One FL round on a client: start from the global model, train on local data only.
    mu > 0 adds the FedProx proximal term. restrict=True is FedRS (Li & Zhan, KDD 2021): the logits
    of the classes this site has never seen are scaled by alpha (0 = removed), so a site does not
    push down the attack families it has never met.
    Classes are re-weighted so rare attacks still count."""
    rng = np.random.default_rng(seed)
    g = as_arrays(global_w)
    W, b = g["coef"].copy(), g["intercept"].copy()
    counts = np.bincount(y, minlength=K).astype(float)
    # square-root class balancing: rare attacks count more, without drowning the normal traffic
    cw = np.sqrt(np.where(counts > 0, len(y) / (np.maximum(counts, 1) * max((counts > 0).sum(), 1)), 0.0))
    sw = np.clip(cw[y], 0, 20)
    Y = np.eye(K)[y]
    absent = (counts == 0) if restrict else np.zeros(K, dtype=bool)
    for _ in range(epochs):
        order = rng.permutation(len(y))
        for s in range(0, len(y), batch):
            i = order[s:s + batch]
            z = X[i] @ W.T + b
            if alpha > 0:
                z[:, absent] *= alpha
            else:
                z[:, absent] = -np.inf
            z -= z.max(axis=1, keepdims=True)
            p = np.exp(z); p /= p.sum(axis=1, keepdims=True)
            err = (p - Y[i]) * sw[i, None] / sw[i].sum()
            gW = err.T @ X[i] + l2 * W + mu * (W - g["coef"])
            gb = err.sum(axis=0) + mu * (b - g["intercept"])
            if absent.any():                               # chain rule through the alpha scaling
                gW[absent] = alpha * (err.T @ X[i])[absent] + l2 * W[absent] + mu * (W - g["coef"])[absent]
                gb[absent] = alpha * err.sum(axis=0)[absent] + mu * (b - g["intercept"])[absent]
            W -= lr * gW
            b -= lr * gb
    return {"coef": W, "intercept": b}


# ---------------------------------------------------------------- poisoning (malicious client)
def poison_labels(y, mode):
    """Label flipping: the attacker relabels every attack as BENIGN, to teach the global model
    to let attacks through."""
    if mode in ("labelflip", "boost"):
        y = np.where(y != BENIGN, BENIGN, y)
    return y


def poison_update(local_w, global_w, mode, boost=10.0):
    """Model replacement: the attacker multiplies its change so it dominates the average."""
    if mode != "boost":
        return local_w
    l, g = as_arrays(local_w), as_arrays(global_w)
    return {k: g[k] + boost * (l[k] - g[k]) for k in ("coef", "intercept")}


# ---------------------------------------------------------------- aggregation
def _flat(w):
    w = as_arrays(w)
    return np.concatenate([w["coef"].ravel(), w["intercept"]])


def _unflat(v):
    return {"coef": v[:K * D].reshape(K, D), "intercept": v[K * D:]}


def aggregate(updates, rule="fedavg", f=1, global_w=None, server_w=None):
    """updates: list of {"n", "coef", "intercept"}. Returns (global weights, info dict).
    fltrust needs global_w and server_w = the model the server trained on its small trusted set."""
    V = np.array([_flat(u) for u in updates])
    n = np.array([u["n"] for u in updates], dtype=float)
    chosen = list(range(len(updates)))
    info = {"rule": rule}
    if rule == "fltrust":                       # Cao et al., NDSS 2021
        g = _flat(global_w)
        ds = _flat(server_w) - g
        Dl = V - g
        cos = Dl @ ds / (np.linalg.norm(Dl, axis=1) * np.linalg.norm(ds) + 1e-12)
        trust = np.maximum(cos, 0)
        Dn = Dl * (np.linalg.norm(ds) / (np.linalg.norm(Dl, axis=1) + 1e-12))[:, None]
        v = g + (trust[:, None] * Dn).sum(axis=0) / max(trust.sum(), 1e-12)
        chosen = [i for i, t in enumerate(trust) if t > 0]
        info["trust"] = trust.round(3).tolist()
    elif rule == "fedavg" or len(updates) < 3:
        v = (V * (n / n.sum())[:, None]).sum(axis=0)
    elif rule == "median":
        v = np.median(V, axis=0)
    elif rule == "trimmed":                     # drop the f largest and f smallest values per coordinate
        S = np.sort(V, axis=0)
        v = S[f:len(V) - f].mean(axis=0)
    elif rule == "krum":                        # keep the update closest to its neighbours
        m = max(len(V) - f - 2, 1)
        d = ((V[:, None, :] - V[None, :, :]) ** 2).sum(axis=2)
        scores = [np.sort(np.delete(d[i], i))[:m].sum() for i in range(len(V))]
        best = int(np.argmin(scores))
        chosen = [best]
        v = V[best]
    else:
        raise ValueError(f"unknown aggregation rule {rule}")
    info["kept"] = chosen
    return _unflat(v), info


def fedavg(updates):
    return aggregate(updates, "fedavg")[0]


def suspicion_scores(updates, global_w):
    """Anomaly score per client: distance of its change to the median change, divided by the
    median of these distances. Honest clients stay near 1; a boosted or very different update
    stands out (score > 3 = flagged). Also returns the cosine with the median change."""
    g = _flat(global_w)
    Dl = np.array([_flat(u) - g for u in updates])
    med = np.median(Dl, axis=0)
    dist = np.linalg.norm(Dl - med, axis=1)
    score = dist / max(np.median(dist), 1e-12)
    cos = (Dl @ med) / (np.linalg.norm(Dl, axis=1) * max(np.linalg.norm(med), 1e-12) + 1e-12)
    return score, cos


def validation_scores(updates, X_root, y_root):
    """Second check, done by the server on its small trusted set: share of attacks that each
    client's model still detects. A client that teaches 'attacks are normal' collapses here,
    even when its update is small (plain label flipping is invisible to the distance check)."""
    out = []
    for u in updates:
        pred = predict(X_root, u)
        att = y_root != BENIGN
        out.append(float((pred[att] != BENIGN).mean()) if att.any() else 1.0)
    return np.array(out)


def flag_clients(updates, global_w, root=None, dist_thr=3.0, val_ratio=0.5):
    """Returns (flags, distance scores, validation recalls). A client is flagged when its change is
    far from the others (score > dist_thr) or when, on the trusted set, its model detects less than
    val_ratio x the median detection rate of the clients."""
    score, _ = suspicion_scores(updates, global_w)
    flags = score > dist_thr
    val = None
    if root is not None:
        val = validation_scores(updates, *root)
        flags |= val < val_ratio * np.median(val)
    return flags, score, val


# ---------------------------------------------------------------- metrics
def evaluate(y, proba):
    """Multi-class + binary (attack vs normal) metrics. 'recall' = share of attacks detected."""
    y = np.asarray(y)
    pred = np.asarray(proba).argmax(axis=1)
    acc = float((pred == y).mean())
    att, alert = y != BENIGN, pred != BENIGN
    tp, fp = int((att & alert).sum()), int((~att & alert).sum())
    fn, tn = int((att & ~alert).sum()), int((~att & ~alert).sum())
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    f1s, per_class = [], {}
    for k in range(K):
        if (y == k).sum() == 0:
            continue
        tpk = ((pred == k) & (y == k)).sum(); fpk = ((pred == k) & (y != k)).sum(); fnk = ((pred != k) & (y == k)).sum()
        pk = tpk / (tpk + fpk) if tpk + fpk else 0.0
        rk = tpk / (tpk + fnk) if tpk + fnk else 0.0
        f1s.append(2 * pk * rk / (pk + rk) if pk + rk else 0.0)
        per_class[CLASSES[k]] = round(float(rk), 4)
    return {
        "accuracy": round(acc, 4), "precision": round(prec, 4), "recall": round(rec, 4), "f1": round(f1, 4),
        "fpr": round(fp / (fp + tn), 4) if fp + tn else 0.0, "macro_f1": round(float(np.mean(f1s)), 4),
        "per_class_recall": per_class,
    }
