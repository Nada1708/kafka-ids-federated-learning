"""Live dashboard:  streamlit run dashboard.py"""
import os
import time
import uuid
from collections import deque

import pandas as pd
import streamlit as st

from config import TOPIC_DETECTIONS
from kafka_utils import make_consumer, read_json

st.set_page_config(page_title="Kafka IDS - live", layout="wide")
st.title("Real-time intrusion detection - Kafka + Spark + Federated Learning")


@st.cache_resource
def get_consumer():
    c = make_consumer(f"dashboard-{uuid.uuid4().hex[:6]}", "latest")
    c.subscribe([TOPIC_DETECTIONS])
    return c


consumer = get_consumer()
recent = deque(maxlen=20000)
placeholder = st.empty()

while True:
    for _ in range(3000):                      # drain what arrived since last refresh
        rec = read_json(consumer.poll(0.01))
        if rec is None:
            break
        recent.append(rec)

    with placeholder.container():
        if not recent:
            st.info("Waiting for detections... (start the producer, the FL clients and detector.py)")
        else:
            df = pd.DataFrame(recent)
            now = time.time()
            last10 = df[df["ts"] > now - 10]
            correct = (df["pred"] == df["label"]).mean()
            tp = int(((df.pred == 1) & (df.label == 1)).sum()); fp = int(((df.pred == 1) & (df.label == 0)).sum())
            fn = int(((df.pred == 0) & (df.label == 1)).sum()); tn = int(((df.pred == 0) & (df.label == 0)).sum())

            c1, c2, c3, c4, c5 = st.columns(5)
            c1.metric("Flows analysed", f"{len(df):,}")
            c2.metric("Flows / s (last 10 s)", f"{len(last10) / 10:.0f}")
            c3.metric("Alerts raised", f"{int(df['pred'].sum()):,}")
            c4.metric("Live accuracy", f"{correct:.1%}")
            c5.metric("Global model round", int(df["model_round"].iloc[-1]))

            left, right = st.columns(2)
            with left:
                st.subheader("Traffic per second")
                per_s = (df.assign(sec=pd.to_datetime(df["ts"].astype(int), unit="s"))
                         .groupby("sec").agg(flows=("pred", "size"), alerts=("pred", "sum")).tail(120))
                st.line_chart(per_s)
                st.subheader("Confusion matrix (live)")
                st.table(pd.DataFrame({"predicted normal": [tn, fn], "predicted attack": [fp, tp]},
                                      index=["really normal", "really attack"]))
            with right:
                st.subheader("Federated model quality per round (test set)")
                if os.path.exists("metrics/fl_metrics.csv"):
                    fl = pd.read_csv("metrics/fl_metrics.csv")
                    if len(fl):
                        cols = [c for c in ["accuracy", "recall", "f1", "macro_f1"] if c in fl.columns]
                        st.line_chart(fl.set_index("round")[cols])
                if "pred_family" in df.columns:
                    st.subheader("Alerts by predicted attack family")
                    st.bar_chart(df[df["pred"] == 1]["pred_family"].value_counts())
                if os.path.exists("metrics/fl_security.csv"):
                    sec = pd.read_csv("metrics/fl_security.csv")
                    if len(sec):
                        st.subheader("FL security: suspicion score per client (> 3 = flagged)")
                        st.line_chart(sec.pivot_table(index="round", columns="client", values="score"))
                st.subheader("Latest alerts")
                cols = [c for c in ["flow_id", "site", "port", "attack", "pred_family", "prob", "model_round"] if c in df.columns]
                alerts = df[df["pred"] == 1].tail(12)[cols]
                st.dataframe(alerts.iloc[::-1], hide_index=True)
    time.sleep(1)
