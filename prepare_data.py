"""ETL step: CIC-IDS2017 CSV(s) -> data/stream.csv (replayed live) + data/test.csv (held-out evaluation).

Usage:
    python prepare_data.py --input "path/to/Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv"
    python prepare_data.py --input "MachineLearningCVE/*.csv" --rows 200000
"""
import argparse
import glob
import os

import numpy as np
import pandas as pd

from config import FEATURE_MAP, FEATURES, MAX_ABS

ap = argparse.ArgumentParser()
ap.add_argument("--input", nargs="+", required=True, help="CSV file(s) or glob pattern(s)")
ap.add_argument("--rows", type=int, default=150_000, help="rows to keep in total (keeps the demo light)")
ap.add_argument("--test-size", type=float, default=0.2)
ap.add_argument("--out", default="data")
args = ap.parse_args()

files = sorted({f for pattern in args.input for f in glob.glob(pattern)})
if not files:
    raise SystemExit(f"No file matches {args.input}")

frames = []
for f in files:
    print("Reading", f)
    df = pd.read_csv(f, low_memory=False, encoding="latin-1")
    df.columns = df.columns.str.strip()          # CIC-IDS2017 headers have leading spaces
    missing = [c for c in list(FEATURE_MAP) + ["Label"] if c not in df.columns]
    if missing:
        raise SystemExit(f"{f}: missing columns {missing}")
    frames.append(df[list(FEATURE_MAP) + ["Label"]])
df = pd.concat(frames, ignore_index=True).rename(columns=FEATURE_MAP)

df["attack"] = df["Label"].astype(str).str.strip()
df["label"] = (df["attack"].str.upper() != "BENIGN").astype(int)
df = df.drop(columns="Label")
for c in FEATURES:
    df[c] = pd.to_numeric(df[c], errors="coerce")

X = df[FEATURES].astype(float)
bad = (~(np.isfinite(X) & (X.abs() < MAX_ABS)).all(axis=1)).sum()
print(f"\nRows read: {len(df):,} | rows with NaN/inf (Spark will drop them): {bad:,}")
print("Traffic types:\n", df["attack"].value_counts().to_string())
os.makedirs("metrics", exist_ok=True)
(df["attack"].value_counts().rename_axis("attack").reset_index(name="flows")
   .assign(rows_read=len(df), rows_invalid=int(bad))
   .to_csv("metrics/dataset_stats.csv", index=False))

if args.rows < len(df):
    df = df.sample(n=args.rows, random_state=42)
df = df.sample(frac=1, random_state=42).reset_index(drop=True)   # shuffle

test = df.sample(frac=args.test_size, random_state=42)
stream = df.drop(test.index)

os.makedirs(args.out, exist_ok=True)
stream.to_csv(os.path.join(args.out, "stream.csv"), index=False)
test.to_csv(os.path.join(args.out, "test.csv"), index=False)
print(f"\nstream.csv: {len(stream):,} rows | test.csv: {len(test):,} rows | attack share: {df['label'].mean():.1%}")
