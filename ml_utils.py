"""ML helpers shared by the FL clients, the aggregator, the detector and the baseline."""
import numpy as np
import pandas as pd
from sklearn.linear_model import SGDClassifier
from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score

from config import FEATURES, MAX_ABS, SCALE


def clean_transform(df: pd.DataFrame):
    """Same cleaning + normalisation as the Spark job, in pandas (used for test set and baseline)."""
    X = df[FEATURES].apply(pd.to_numeric, errors="coerce").astype(float)
    mask = (np.isfinite(X) & (X.abs() < MAX_ABS)).all(axis=1)
    X = np.log1p(X[mask].clip(lower=0)) / SCALE
    y = df.loc[mask, "label"].astype(int).values
    return X.values, y


def new_model(seed: int = 0) -> SGDClassifier:
    # Logistic regression trained by SGD: light, supports incremental training (partial_fit),
    # and its weights are a small vector that is easy to send over Kafka.
    return SGDClassifier(loss="log_loss", alpha=1e-4, random_state=seed)


def local_train(clf, X, y, epochs, global_weights=None, first=False):
    """One FL round on a client: start from the global model, train on local data only."""
    if global_weights is not None:
        clf.coef_ = np.array(global_weights["coef"], dtype=float).reshape(1, -1)
        clf.intercept_ = np.array(global_weights["intercept"], dtype=float).reshape(1)
    for e in range(epochs):
        if first and e == 0:
            clf.partial_fit(X, y, classes=np.array([0, 1]))
        else:
            clf.partial_fit(X, y)
    return clf


def fedavg(updates):
    """FedAvg: average of client weights, weighted by how many samples each client used."""
    n = np.array([u["n"] for u in updates], dtype=float)
    coefs = np.array([u["coef"] for u in updates], dtype=float)
    inters = np.array([u["intercept"] for u in updates], dtype=float).reshape(len(updates), -1)
    w = n / n.sum()
    return {
        "coef": (coefs * w[:, None]).sum(axis=0).tolist(),
        "intercept": (inters * w[:, None]).sum(axis=0).tolist(),
    }


def predict_proba(X, weights):
    z = np.asarray(X) @ np.asarray(weights["coef"]).ravel() + float(np.ravel(weights["intercept"])[0])
    return 1.0 / (1.0 + np.exp(-np.clip(z, -50, 50)))


def evaluate(y, proba, thr=0.5):
    pred = (proba >= thr).astype(int)
    return {
        "accuracy": round(accuracy_score(y, pred), 4),
        "precision": round(precision_score(y, pred, zero_division=0), 4),
        "recall": round(recall_score(y, pred, zero_division=0), 4),
        "f1": round(f1_score(y, pred, zero_division=0), 4),
    }
