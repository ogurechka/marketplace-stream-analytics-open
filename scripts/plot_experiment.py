
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "experiment_01"
FIGURES = RESULTS / "figures"

FIGURES.mkdir(exist_ok=True)

with (RESULTS / "performance_summary.csv").open(
    encoding="utf-8"
) as f:
    data = list(csv.DictReader(f))

profiles = ["LOW", "MEDIUM", "HIGH"]

data = [
    next(
        row for row in data
        if row["load_profile"] == profile
    )
    for profile in profiles
]

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 11,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.axisbelow": True,
    "figure.facecolor": "white",
    "axes.facecolor": "white"
})

colors = ["#202020", "#C6402C", "#A0A0A0"]

x = list(range(len(profiles)))


def values(metric, statistic):
    return [
        float(row[f"{metric}_{statistic}"])
        for row in data
    ]


def save_figure(fig, name):

    fig.tight_layout()

    for extension in ("png", "svg"):

        path = FIGURES / f"{name}.{extension}"

        with path.open("xb") as f:
            fig.savefig(
                f,
                format=extension,
                dpi=300,
                bbox_inches="tight"
            )

    plt.close(fig)


# 1. Интенсивность и пропускная способность

fig, ax = plt.subplots(figsize=(8, 4.5))

width = 0.25

ax.bar(
    [i - width for i in x],
    [float(row["target_rate"]) for row in data],
    width,
    label="Заданная интенсивность",
    color=colors[2]
)

ax.bar(
    x,
    values("send_rate", "mean"),
    width,
    yerr=values("send_rate", "std"),
    capsize=4,
    label="Оценочная интенсивность отправки",
    color=colors[0]
)

ax.bar(
    [i + width for i in x],
    values("throughput", "mean"),
    width,
    yerr=values("throughput", "std"),
    capsize=4,
    label="Эффективная пропускная способность",
    color=colors[1]
)

ax.set_xticks(x, profiles)
ax.set_xlabel("Режим нагрузки")
ax.set_ylabel("Событий/с")
ax.grid(axis="y", alpha=0.15)
ax.legend(frameon=False, fontsize=9)

save_figure(fig, "01_throughput")


# 2. Задержка обработки

fig, ax = plt.subplots(figsize=(8, 4.5))

metrics = [
    ("mean_latency_ms", "Средняя задержка"),
    ("p50_latency_ms", "P50"),
    ("p95_latency_ms", "P95")
]

for index, (metric, label) in enumerate(metrics):

    ax.errorbar(
        x,
        values(metric, "mean"),
        yerr=values(metric, "std"),
        marker="o",
        linewidth=2,
        capsize=4,
        label=label,
        color=colors[index]
    )

ax.set_xticks(x, profiles)
ax.set_xlabel("Режим нагрузки")
ax.set_ylabel("Задержка, мс")
ax.grid(axis="y", alpha=0.15)
ax.legend(frameon=False)

save_figure(fig, "02_latency")


# 3. Продолжительность прогона

fig, ax = plt.subplots(figsize=(8, 4.5))

ax.bar(
    [i - 0.18 for i in x],
    values("send_duration_s", "mean"),
    0.36,
    yerr=values("send_duration_s", "std"),
    capsize=4,
    color=colors[0],
    label="Продолжительность отправки"
)

ax.bar(
    [i + 0.18 for i in x],
    values("duration_s", "mean"),
    0.36,
    yerr=values("duration_s", "std"),
    capsize=4,
    color=colors[1],
    label="От первой отправки до последней обработки"
)

ax.set_xticks(x, profiles)
ax.set_xlabel("Режим нагрузки")
ax.set_ylabel("Время, с")
ax.grid(axis="y", alpha=0.15)
ax.legend(frameon=False)

save_figure(fig, "03_processing_duration")

print("All experiment figures saved.")
