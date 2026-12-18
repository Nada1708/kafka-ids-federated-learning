"""ETL step: CIC-IDS2017 CSV(s) -> data/stream.csv (replayed live) + data/test.csv (held-out evaluation).

v2: multi-class. Raw labels are grouped into attack families (config.CLASSES), every family is
sampled with a cap (rare attacks are all kept), and every flow gets a site for the IID and the
non-IID split (config.SITE_FAMILIES).

Usage:
    python prepare_data.py --input "MachineLearningCVE/*.csv"                 # all attacks (v2)
    python prepare_data.py --input "Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv"   # DDoS only (v1)
"""
import argparse
import glob
import os

import numpy as np
import pandas as pd

from config import CLASSES, FEATURE_MAP, FEATURES, MAX_ABS, NUM_CLIENTS, SITE_FAMILIES
from ml_utils import family

ap = argparse.ArgumentParser()
ap.add_argument("--input", nargs="+", required=True, help="CSV file(s) or glob pattern(s)")
ap.add_argument("--benign", type=int, default=70_000, help="BENIGN flows to keep")
ap.add_argument("--cap", type=int, default=25_000, help="max flows per attack family")
ap.add_argument("--test-size", type=float, default=0.2)
ap.add_argument("--out", default="data")
args = ap.parse_args()

files = sorted({f for pattern in args.input for f in glob.glob(pattern)})
if not files:
    raise SystemExit(f"No file matches {args.input}")

frames = []
for f in files:
    print("Reading", f)
    wanted = set(FEATURE_MAP) | {"Label"}
    df = pd.read_csv(f, low_memory=False, encoding="latin-1", usecols=lambda c: c.strip() in wanted)
    df.columns = df.columns.str.strip()          # CIC-IDS2017 headers have leading spaces
    missing = [c for c in wanted if c not in df.columns]
    if missing:
        raise SystemExit(f"{f}: missing columns {missing}")
    # keep memory low: BENIGN is pre-sampled per file (the attacks are all kept at this stage)
    benign = df["Label"].astype(str).str.strip() == "BENIGN"
    nb = benign.sum()
    if nb > args.benign:
        drop = df[benign].sample(n=nb - args.benign, random_state=42).index
        df = df.drop(index=drop)
    frames.append(df[list(FEATURE_MAP) + ["Label"]])
df = pd.concat(frames, ignore_index=True).rename(columns=FEATURE_MAP)

df["attack"] = df["Label"].astype(str).str.strip()
df["family"] = df["attack"].map(family)
dropped = df["family"].isna().sum()
df = df.dropna(subset=["family"]).drop(columns="Label")
for c in FEATURES:
    df[c] = pd.to_numeric(df[c], errors="coerce")

X = df[FEATURES].astype(float)
bad = (~(np.isfinite(X) & (X.abs() < MAX_ABS)).all(axis=1)).sum()
print(f"\nRows read: {len(df) + dropped:,} | rare labels dropped: {dropped:,} | rows with NaN/inf (Spark drops them): {bad:,}")
print("Families (before sampling):\n", df["family"].value_counts().to_string())
os.makedirs("metrics", exist_ok=True)
(df.groupby(["family", "attack"]).size().rename("flows").reset_index()
   .assign(rows_read=len(df) + dropped, rows_invalid=int(bad))
   .to_csv("metrics/dataset_stats.csv", index=False))

# Sampling: BENIGN capped at --benign, every attack family capped at --cap
parts = []
for fam, g in df.groupby("family"):
    cap = args.benign if fam == "BENIGN" else args.cap
    parts.append(g.sample(n=min(cap, len(g)), random_state=42))
df = pd.concat(parts).sample(frac=1, random_state=42).reset_index(drop=True)
df["cls"] = df["family"].map({c: i for i, c in enumerate(CLASSES)}).astype(int)
df["label"] = (df["family"] != "BENIGN").astype(int)

# Sites: IID = random; non-IID = each attack family belongs to one site, BENIGN spread evenly
rng = np.random.default_rng(42)
df["site_iid"] = rng.integers(0, NUM_CLIENTS, len(df))
owner = {fam: s for s, fams in SITE_FAMILIES.items() for fam in fams}
df["site_noniid"] = [owner.get(f, s) for f, s in zip(df["family"], df["site_iid"])]

# Stratified test split
test = df.groupby("family").sample(frac=args.test_size, random_state=42)
stream = df.drop(test.index)
# Small trusted set kept by the server (FLTrust): 100 flows per family, never sent by the producer
root = stream.groupby("family").sample(frac=1.0, random_state=7).groupby("family").head(100)
stream = stream.drop(root.index)

os.makedirs(args.out, exist_ok=True)
stream.to_csv(os.path.join(args.out, "stream.csv"), index=False)
test.to_csv(os.path.join(args.out, "test.csv"), index=False)
root.to_csv(os.path.join(args.out, "root.csv"), index=False)
print(f"\nstream.csv: {len(stream):,} rows | test.csv: {len(test):,} rows | root.csv (server, FLTrust): {len(root):,} rows"
      f" | attack share: {df['label'].mean():.1%}")
print("Kept per family:\n", df["family"].value_counts().to_string())
print("Non-IID sites:\n", pd.crosstab(df["family"], df["site_noniid"]).to_string())
