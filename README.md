# Real-time Intrusion Detection with Apache Kafka, Spark and Secure Federated Learning

Big Data module project – ENSA Béni Mellal
Team: Elaali Nada, Tifardine Ikram

**v2** adds two things on top of the v1 pipeline (Kafka → Spark → federated learning → live detection):

1. **Multi-attack, non-IID sites.** Six attack families of CIC-IDS2017 (DoS, DDoS, PortScan, Bot, brute force, web attacks) and three sites that are *not* hit by the same attacks. FedAvg is compared with FedProx and FedRS (restricted softmax), which fixes most of the non-IID loss.
2. **Security of federated learning.** A malicious site poisons the model (label flipping, or label flipping with its change multiplied by 10). The server checks every update twice (distance to the others, and detection rate on a small trusted set) and leaves the flagged clients out. These checks are compared with the robust aggregation rules from the literature (median, Krum, FLTrust).

## Architecture

```
CIC-IDS2017 CSV ──ETL──> producer.py ──> [network-flows] (partition = site) ──> Spark Structured Streaming
                                                                                │  cleaning (NaN/inf/outliers)
                                                                                │  normalisation log1p(x)/borne du champ
                                                                                │  10 s window stats (console)
                                                                                ▼
                                                     [clean-flows] (partition k = data of site k only)
                               ┌──────────────────────────────┼──────────────────────────┐
                               ▼                              ▼                          ▼
                     site A: DoS, DDoS             site B: PortScan, Bot      site C: brute force, web
                     fl_client.py --id 1           fl_client.py --id 2        fl_client.py --id 3 [--malicious boost]
                               └────────────> [model-updates] <──────────────────────────┘   (weights only)
                                                      │
                          aggregator.py: 1) checks every update (distance + trusted set)
                                         2) aggregation (fedavg | median | krum | fltrust, optional exclusion)
                                                      │
                                               [global-model] ──> back to the clients (next round)
                                                      │
                     detector.py (normal / attack family for every flow) ──> [detections] ──> dashboard.py
```

| Component | Role |
|---|---|
| `prepare_data.py` | ETL: reads CIC-IDS2017, 25 features, groups labels into 7 classes, capped sampling per family, IID and non-IID sites, test set, small trusted set for the server |
| `producer.py` | Replays flows into Kafka, each flow on the partition of its site (`--split noniid` or `iid`) |
| `spark/stream_cleaning.py` | Spark Structured Streaming: parsing, cleaning, normalisation, windowed stats; keeps every site on its own partition |
| `fl_client.py` | Federated client: reads only its partition, trains locally (FedAvg / FedProx `--mu` / FedRS), sends weights only. `--malicious labelflip|boost` turns it into an attacker |
| `aggregator.py` | FL server: anomaly checks, aggregation (`--rule`, `--exclude-flagged`), publishes the global model, logs `metrics/fl_metrics.csv` and `metrics/fl_security.csv` |
| `detector.py` | Real-time detection with the latest global model (alert + predicted family) |
| `dashboard.py` | Live dashboard: traffic, alerts by family, confusion matrix, FL metrics, suspicion score per client |
| `baseline_centralized.py` | Same model trained centrally (reference) |
| `fl_experiments.py` | Offline test bench (no Kafka, ~1 min): heterogeneity and security experiments, tables and figures |

Model: multinomial logistic regression (7 classes, 25 features) written in NumPy, so that every training step can be changed (FedProx term, FedRS, poisoning) and the weights (182 numbers) stay tiny on Kafka.

## Setup (once)

Double-click **`1_INSTALLER.bat`**. It checks Docker, installs the Python libraries, takes the dataset
(`MachineLearningCSV.zip` from your Downloads folder if it is there, otherwise the 6 useful days from a mirror), runs the ETL and starts Kafka + Spark.

Manual equivalent:
```
pip install -r requirements.txt
python prepare_data.py --input "data/cic/*.csv"
docker compose up -d
```

## Run

| Script | What it does |
|---|---|
| `2_LANCER_DEMO.bat` | Full live demo: Spark, aggregator, 3 honest clients, detector, dashboard, producer |
| `5_DEMO_ATTAQUE.bat` | Same, but client 3 is malicious (`--malicious boost`) and the aggregator excludes flagged clients |
| `6_EXPERIENCES.bat` | Offline test bench → `metrics/exp_*.csv`, `report/figures/exp_*.png` |
| `3_RESULTATS_RAPPORT.bat` | Centralised baseline + report figures after a live run |
| `4_ARRETER.bat` | Stops everything |

Manual run (one terminal per line):
```
docker compose up -d
python aggregator.py --exclude-flagged          # or --rule median | krum | fltrust
python fl_client.py --id 1
python fl_client.py --id 2
python fl_client.py --id 3                      # add --malicious boost for the attack demo
python detector.py
streamlit run dashboard.py
python producer.py --rate 300 --loop            # --split iid for identical sites
```

## Main settings (`config.py`)

`CLASSES`, `SITE_FAMILIES` (which site sees which attacks), `ROUNDS`, `BATCH_PER_ROUND`, `LOCAL_EPOCHS`,
`LEARNING_RATE`, `FEDPROX_MU`, `RESTRICT_SOFTMAX` / `FEDRS_ALPHA`, `AGG_RULE`.

## Results (offline test bench, real CIC-IDS2017 data, 15 rounds x 2000 flows per site)

| Setting | Accuracy | Macro-F1 | Attacks detected | False alarms |
|---|---|---|---|---|
| Centralised (reference) | 0.944 | 0.843 | 0.957 | 0.057 |
| FedAvg, IID sites | 0.936 | 0.866 | 0.989 | 0.115 |
| FedAvg, non-IID sites | 0.734 | 0.582 | 0.544 | 0.012 |
| FedProx (mu=0.01), non-IID | 0.756 | 0.614 | 0.594 | 0.017 |
| **FedRS, non-IID** | **0.929** | **0.825** | **0.979** | 0.117 |

| Malicious site 3 | FedAvg | Median | Krum | FLTrust | Exclusion (distance + trusted set) |
|---|---|---|---|---|---|
| none (attacks detected) | 0.968 | 0.214 | 0.289 | 0.956 | 0.968 |
| label flipping | 0.478 | 0.005 | 0.289 | 0.863 | **0.823** (flagged 100 %) |
| label flipping x10 | 0.217 | 0.004 | 0.675 | 0.863 | **0.823** (flagged 100 %) |

Honest clients are never flagged. Median and Krum fail with non-IID sites: each site is the only one to know its attack families, so the "majority" erases them.

## Limits

- Replayed 2017 traffic; the trusted set of the server assumes the server owns a few labelled flows of every family.
- A single Kafka broker without TLS or authentication.
- Hyper-parameters (FedProx mu, FedRS alpha) are chosen on the test set by the test bench: there is no separate validation set.

## Troubleshooting

- *"Topic not found"*: Kafka is not ready yet; wait 20 s after `docker compose up -d`.
- Clients wait forever for data: start the producer **after** the clients; check `docker logs spark`.
- Fresh restart: `docker compose down` then `docker compose up -d` (topics and Spark checkpoints are reset).
- v1 data files (DDoS only) still work: the pipeline then has only two classes in use.
