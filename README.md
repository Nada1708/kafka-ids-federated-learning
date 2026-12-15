# Real-time Intrusion Detection with Apache Kafka, Spark and Federated Learning

Big Data module – TP 8 (Project 2/2) – ENSA Béni Mellal
Team: Elaali Nada, Tifardine Ikram

## Architecture

```
CIC-IDS2017 CSV ──ETL──> producer.py ──> [network-flows] ──> Spark Structured Streaming
                                                              │  cleaning (NaN/inf/outliers)
                                                              │  normalisation log1p(x)/28
                                                              │  10 s window stats (console)
                                                              ▼
                                                        [clean-flows] (3 partitions = 3 sites)
                               ┌──────────────────────────────┼──────────────────────────┐
                               ▼                              ▼                          ▼
                        fl_client.py --id 1          fl_client.py --id 2        fl_client.py --id 3
                        (local data stays here, only model weights leave)
                               └────────────> [model-updates] <──────────────────────────┘
                                                      │
                                                aggregator.py  (FedAvg + test-set evaluation)
                                                      │
                                               [global-model] ──> back to the clients (next round)
                                                      │
                     detector.py (applies latest global model to every flow) ──> [detections]
                                                                                       │
                                                                        dashboard.py (Streamlit)
```

| Component | Role |
|---|---|
| `prepare_data.py` | ETL: reads CIC-IDS2017, selects 16 features, binary label, sampling, train/test split |
| `producer.py` | Replays flows into Kafka as a live stream (configurable rate) |
| `spark/stream_cleaning.py` | Spark Structured Streaming: parsing, cleaning, normalisation, windowed stats |
| `fl_client.py` | Federated client: trains locally on its own partition, sends weights only |
| `aggregator.py` | FL server: FedAvg, publishes global model, logs metrics per round |
| `detector.py` | Real-time detection with the latest global model |
| `dashboard.py` | Live dashboard (traffic, alerts, live confusion matrix, FL metrics) |
| `baseline_centralized.py` | Same model trained centrally → comparison plot `metrics/comparison.png` |

Model: logistic regression trained by SGD (`SGDClassifier`, `partial_fit`), chosen because it trains incrementally on streams, is light on CPU, and its weights (17 numbers) are tiny to send over Kafka.

## Setup (once)

1. Install Docker Desktop and Python 3.10+.
2. `pip install -r requirements.txt`
3. Download CIC-IDS2017 (`MachineLearningCSV.zip`) from https://www.unb.ca/cic/datasets/ids-2017.html (or Kaggle "CICIDS2017"), and take e.g. `Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv`.
4. ETL:
   ```
   python prepare_data.py --input "path/to/Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv"
   ```
   (several files: `--input "MachineLearningCVE/*.csv" --rows 200000`)

## Run (one terminal per line, in this order)

```
docker compose up -d                 # Kafka + topics + Spark (first time: ~2 min, downloads images/jars)
docker logs -f spark                 # wait for "Spark streaming job started"
python aggregator.py
python fl_client.py --id 1
python fl_client.py --id 2
python fl_client.py --id 3
python detector.py
streamlit run dashboard.py
python producer.py --rate 300        # starts the stream: everything begins moving
```

Training takes ~15 rounds × 20 s ≈ 5 min at 300 flows/s. Then:

```
python baseline_centralized.py       # centralised vs federated comparison -> metrics/comparison.png
docker logs spark                    # windowed stats tables (screenshot them for the report)
```

Stop: Ctrl+C in each terminal, then `docker compose down`.

## Settings

All in `config.py`: number of clients, rounds, batch size per round, local epochs, features.

## Troubleshooting

- *"Topic not found"*: Kafka is not ready yet; wait 20 s after `docker compose up -d`.
- Clients wait forever for data: start the producer **after** the clients; check `docker logs spark`.
- Fresh restart: `docker compose down` then `docker compose up -d` (topics and Spark checkpoints are reset).
