"""Shared settings. No heavy imports here: the Spark container imports this file too."""

# Host scripts talk to Kafka on localhost:9094 (Spark, inside Docker, uses kafka:9092)
BOOTSTRAP = "localhost:9094"

TOPIC_RAW = "network-flows"        # raw flows from the producer
TOPIC_CLEAN = "clean-flows"        # cleaned + normalised flows from Spark
TOPIC_UPDATES = "model-updates"    # local model weights from FL clients
TOPIC_GLOBAL = "global-model"      # aggregated (FedAvg) global model
TOPIC_DETECTIONS = "detections"    # real-time predictions for the dashboard

# CIC-IDS2017 column -> short name used everywhere in the pipeline
FEATURE_MAP = {
    "Destination Port": "dst_port",
    "Flow Duration": "flow_duration",
    "Total Fwd Packets": "fwd_pkts",
    "Total Backward Packets": "bwd_pkts",
    "Total Length of Fwd Packets": "fwd_bytes",
    "Total Length of Bwd Packets": "bwd_bytes",
    "Fwd Packet Length Mean": "fwd_pkt_len_mean",
    "Bwd Packet Length Mean": "bwd_pkt_len_mean",
    "Flow Bytes/s": "flow_bytes_s",
    "Flow Packets/s": "flow_pkts_s",
    "Flow IAT Mean": "flow_iat_mean",
    "Packet Length Mean": "pkt_len_mean",
    "Average Packet Size": "avg_pkt_size",
    "SYN Flag Count": "syn_flags",
    "ACK Flag Count": "ack_flags",
    "Init_Win_bytes_forward": "init_win_fwd",
}
FEATURES = list(FEATURE_MAP.values())

# Normalisation: x -> log1p(max(x, 0)) / SCALE  (log1p(1e12) ~ 27.6, so values end up in [0, 1])
# It is stateless, so every client applies the same transform without sharing any data.
SCALE = 28.0
MAX_ABS = 1e12  # larger values (and inf/NaN) are treated as corrupt and dropped

# Federated learning
NUM_CLIENTS = 3          # = number of partitions of clean-flows (one "site" per partition)
ROUNDS = 15
BATCH_PER_ROUND = 2000   # flows each client collects before training a round
LOCAL_EPOCHS = 3
