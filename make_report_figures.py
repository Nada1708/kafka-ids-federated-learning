"""Builds clean, report-ready figures from the run's logs and metrics -> report/figures/*.png
and a results summary -> report/resultats.md

Run after the demo (3_RESULTATS_RAPPORT.bat does it for you).
"""
import os
import re

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
import pandas as pd

OUT = "report/figures"
os.makedirs(OUT, exist_ok=True)
plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False,
                     "figure.dpi": 150, "savefig.bbox": "tight"})
BLUE, ORANGE, GREEN, RED, GREY = "#2563eb", "#ea580c", "#16a34a", "#dc2626", "#6b7280"
made, summary = [], []


def save(fig, name):
    path = os.path.join(OUT, name)
    fig.savefig(path)
    plt.close(fig)
    made.append(path)


# 1. Architecture ------------------------------------------------------------------------
fig, ax = plt.subplots(figsize=(13, 6.2))
ax.set_xlim(0, 13.2); ax.set_ylim(0, 6.2); ax.axis("off")
boxes = {
    "csv": (0.2, 4.6, "CIC-IDS2017\n(ETL pandas)", GREY),
    "prod": (2.4, 4.6, "Producer\nPython", BLUE),
    "raw": (4.6, 4.6, "Topic\nnetwork-flows", ORANGE),
    "spark": (6.8, 4.6, "Spark Structured\nStreaming\n(nettoyage, normalisation,\nfenêtres 10 s)", RED),
    "clean": (9.6, 4.6, "Topic clean-flows\n(3 partitions)", ORANGE),
    "c1": (7.0, 2.5, "Client FL 1", GREEN), "c2": (9.05, 2.5, "Client FL 2", GREEN),
    "c3": (11.1, 2.5, "Client FL 3", GREEN),
    "upd": (9.4, 1.0, "Topic\nmodel-updates", ORANGE),
    "agg": (6.9, 1.0, "Agrégateur\nFedAvg", BLUE),
    "glob": (4.6, 1.0, "Topic\nglobal-model", ORANGE),
    "det": (2.4, 2.5, "Détecteur\ntemps réel", BLUE),
    "dash": (0.2, 2.5, "Dashboard\nStreamlit", GREY),
}
W, H = 1.9, 1.15
for key, (x, y, text, col) in boxes.items():
    w = 2.5 if key == "spark" else W
    h = 1.4 if key == "spark" else H
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.04", fc=col, ec="none", alpha=.15))
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.04", fc="none", ec=col, lw=1.6))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=9.5)


def arrow(a, b, label=None, color="#374151"):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=14, lw=1.3, color=color))
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + .12, label, ha="center", fontsize=8.5, color=color)


arrow((2.1, 5.17), (2.4, 5.17)); arrow((4.3, 5.17), (4.6, 5.17)); arrow((6.5, 5.17), (6.8, 5.17))
arrow((9.3, 5.17), (9.6, 5.17))
arrow((10.2, 4.6), (7.95, 3.65)); arrow((10.55, 4.6), (10.0, 3.65)); arrow((10.9, 4.6), (12.05, 3.65))
arrow((7.95, 2.5), (9.7, 2.15), "poids"); arrow((10.0, 2.5), (10.2, 2.15)); arrow((12.05, 2.5), (10.9, 2.15))
arrow((9.4, 1.57), (8.8, 1.57)); arrow((6.9, 1.57), (6.5, 1.57))
arrow((5.55, 2.15), (7.4, 2.5), color=GREEN); ax.text(6.1, 2.55, "modèle global", fontsize=8.5, color=GREEN, ha="center")
arrow((5.0, 2.15), (4.0, 2.5))
arrow((9.6, 4.75), (4.3, 3.3), color=GREY)
arrow((2.4, 3.07), (2.1, 3.07))
ax.text(6.5, 0.25, "Les données restent chez chaque client : seuls les poids du modèle transitent par Kafka.",
        ha="center", fontsize=10, style="italic", color=GREEN)
ax.set_title("Architecture du système de détection d'intrusions temps réel", fontsize=13, weight="bold")
save(fig, "01_architecture.png")

# 2. Dataset -----------------------------------------------------------------------------
if os.path.exists("metrics/dataset_stats.csv"):
    ds = pd.read_csv("metrics/dataset_stats.csv")
    key = "family" if "family" in ds.columns else "attack"
    agg = ds.groupby(key)["flows"].sum().sort_values(ascending=False)
    fig, ax = plt.subplots(figsize=(7, 3.6))
    cols = [GREEN if a.upper() == "BENIGN" else RED for a in agg.index]
    bars = ax.barh(agg.index, agg.values, color=cols)
    ax.bar_label(bars, labels=[f"{v:,}".replace(",", " ") for v in agg.values], padding=4)
    ax.set_xlabel("Nombre de flux réseau"); ax.invert_yaxis()
    ax.set_title(f"Jeu de données CIC-IDS2017 : {int(ds['rows_read'].iloc[0]):,} flux lus, "
                 f"{int(ds['rows_invalid'].iloc[0]):,} invalides (NaN/inf)".replace(",", " "))
    save(fig, "02_dataset.png")

# 3. Spark windowed statistics -----------------------------------------------------------
if os.path.exists("logs/spark.log"):
    rows = []
    pat = re.compile(r"\|\{([\d\- :]+), ([\d\- :]+)\}\|\s*(\d+)\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|\s*([\d.]+|null)\s*\|")
    for line in open("logs/spark.log", encoding="utf-8", errors="ignore"):
        m = pat.search(line)
        if m:
            rows.append({"start": pd.to_datetime(m.group(1)), "flows": int(m.group(3)),
                         "dropped": int(m.group(4)), "attacks": int(m.group(5))})
    if rows:
        sp = pd.DataFrame(rows).groupby("start").last().sort_index()   # keep final value per window
        sp = sp.iloc[1:-1] if len(sp) > 3 else sp                       # drop partial first/last windows
        fig, ax = plt.subplots(figsize=(10, 3.8))
        ax.plot(sp.index, sp["flows"] / 10, color=BLUE, label="Flux / s")
        ax.plot(sp.index, sp["attacks"] / 10, color=RED, label="Attaques / s")
        ax.fill_between(sp.index, sp["dropped"] / 10, color=GREY, alpha=.4, label="Lignes rejetées / s")
        ax.set_ylabel("Flux par seconde"); ax.legend(frameon=False)
        ax.set_title("Spark Structured Streaming : trafic agrégé par fenêtres de 10 secondes")
        fig.autofmt_xdate()
        save(fig, "03_spark_fenetres.png")
        summary.append(f"- Spark : {sp['flows'].sum():,} flux traités sur {len(sp)} fenêtres de 10 s, "
                       f"débit moyen {sp['flows'].mean() / 10:.0f} flux/s, {sp['dropped'].sum():,} lignes rejetées")

# 4. Federated learning rounds ------------------------------------------------------------
if os.path.exists("metrics/fl_metrics.csv"):
    fl = pd.read_csv("metrics/fl_metrics.csv")
    fig, ax = plt.subplots(figsize=(8, 4))
    for m, c in zip(["accuracy", "precision", "recall", "f1", "macro_f1"], [BLUE, ORANGE, GREEN, RED, GREY]):
        if m in fl.columns:
            ax.plot(fl["round"], fl[m], marker="o", ms=4, color=c,
                    label={"f1": "F1 (attaque/normal)", "macro_f1": "Macro-F1 (familles)"}.get(m, m.capitalize()))
    ax.set_xlabel("Round d'apprentissage fédéré"); ax.set_ylabel("Score (jeu de test)")
    rule = fl["rule"].iloc[0] if "rule" in fl.columns else "fedavg"
    ax.set_title(f"Évolution du modèle global ({rule}, 3 clients)"); ax.legend(frameon=False, ncol=3, loc="lower right", fontsize=8)
    ax.grid(alpha=.25); ax.xaxis.set_major_locator(MaxNLocator(integer=True))
    save(fig, "04_rounds_federes.png")
    last = fl.iloc[-1]
    summary.append(f"- Modèle fédéré (round {int(last['round'])}) : accuracy {last['accuracy']:.3f}, précision "
                   f"{last['precision']:.3f}, rappel {last['recall']:.3f}, F1 {last['f1']:.3f}, "
                   f"macro-F1 {last.get('macro_f1', float('nan')):.3f} "
                   f"({int(last['samples']):,} flux vus, {last['time_s']:.0f} s)")

# 5. Federated vs centralised -------------------------------------------------------------
if os.path.exists("metrics/fl_metrics.csv") and os.path.exists("metrics/central_metrics.csv"):
    ce = pd.read_csv("metrics/central_metrics.csv")
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
    for ax, m in zip(axes, ["accuracy", "f1"]):
        ax.plot(ce["round"], ce[m], marker="o", ms=4, color=GREY, label="Centralisé")
        ax.plot(fl["round"], fl[m], marker="s", ms=4, color=BLUE, label="Fédéré (3 clients)")
        ax.set_title("Accuracy" if m == "accuracy" else "F1-score"); ax.set_xlabel("Round"); ax.grid(alpha=.25)
        ax.legend(frameon=False); ax.xaxis.set_major_locator(MaxNLocator(integer=True))
    fig.suptitle("Apprentissage fédéré vs centralisé (même modèle, même volume de données)", weight="bold", y=1.04)
    save(fig, "05_federe_vs_centralise.png")
    c, f = ce.iloc[-1], fl.iloc[-1]
    summary.append("\n| Métrique | Centralisé | Fédéré |\n|---|---|---|")
    for m in ["accuracy", "precision", "recall", "f1", "macro_f1"]:
        if m in c and m in f:
            summary.append(f"| {m} | {c[m]:.3f} | {f[m]:.3f} |")

# 6. Live confusion matrix ---------------------------------------------------------------
if os.path.exists("metrics/detector_stats.csv"):
    d = pd.read_csv("metrics/detector_stats.csv").iloc[-1]
    mat = [[d["tn"], d["fp"]], [d["fn"], d["tp"]]]
    fig, ax = plt.subplots(figsize=(4.8, 4.2))
    ax.imshow(mat, cmap="Blues")
    for i in range(2):
        for j in range(2):
            ax.text(j, i, f"{int(mat[i][j]):,}".replace(",", " "), ha="center", va="center", fontsize=14,
                    color="white" if mat[i][j] > max(map(max, mat)) / 2 else "black")
    ax.set_xticks([0, 1], ["Normal", "Attaque"]); ax.set_yticks([0, 1], ["Normal", "Attaque"])
    ax.set_xlabel("Prédit"); ax.set_ylabel("Réel")
    ax.set_title(f"Détection temps réel : {int(d['seen']):,} flux".replace(",", " "))
    for s in ax.spines.values():
        s.set_visible(False)
    save(fig, "06_matrice_confusion.png")
    acc = (d["tp"] + d["tn"]) / d["seen"]
    summary.append(f"\n- Détection temps réel : {int(d['seen']):,} flux, accuracy {acc:.3f}, "
                   f"{int(d['tp'] + d['fp']):,} alertes, {int(d['fn'])} attaques manquées")

with open("report/resultats.md", "w", encoding="utf-8") as fh:
    fh.write("# Résultats de l'exécution\n\n" + "\n".join(summary) + "\n")
print("Figures créées :")
for p in made:
    print("  ", p)
print("Résumé chiffré : report/resultats.md")
