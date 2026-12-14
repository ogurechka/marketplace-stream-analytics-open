
import sqlite3
import json
import csv
import statistics as st
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "experiment_01"

DB = RESULTS / "aggregates.sqlite3"

runs = json.loads(
    (RESULTS / "selected_runs.json").read_text(
        encoding="utf-8"
    )
)

target_rates = {
    "LOW": 20,
    "MEDIUM": 50,
    "HIGH": 100
}

measurements = []

with sqlite3.connect(
    f"file:{DB}?mode=ro", uri=True
) as conn:

    for run in runs:

        run_id = run["run_id"]
        profile = run["load_profile"]

        rows = conn.execute("""
            SELECT
                sent_at_ms,
                processed_at_ms,
                latency_ms
            FROM event_metrics
            WHERE run_id = ?
        """, (run_id,)).fetchall()

        count = len(rows)

        if count != 1000:
            raise RuntimeError(
                f"{run_id}: unexpected event count"
            )

        sent = [row[0] for row in rows]
        processed = [row[1] for row in rows]
        latencies = [row[2] for row in rows]

        send_duration = (
            max(sent) - min(sent)
        ) / 1000

        total_duration = (
            max(processed) - min(sent)
        ) / 1000

        if send_duration <= 0 or total_duration <= 0:
            raise RuntimeError(
                f"{run_id}: invalid duration"
            )

        p95 = st.quantiles(
            latencies,
            n=100,
            method="inclusive"
        )[94]

        measurements.append({
            "run_id": run_id,
            "load_profile": profile,
            "event_count": count,
            "target_rate": target_rates[profile],
            "send_rate": (count - 1) / send_duration,
            "throughput": count / total_duration,
            "send_duration_s": send_duration,
            "duration_s": total_duration,
            "mean_latency_ms": st.mean(latencies),
            "p50_latency_ms": st.median(latencies),
            "p95_latency_ms": p95,
            "max_latency_ms": max(latencies),
            "negative_latencies": sum(
                value < 0 for value in latencies
            )
        })

metric_names = [
    "send_rate",
    "throughput",
    "send_duration_s",
    "duration_s",
    "mean_latency_ms",
    "p50_latency_ms",
    "p95_latency_ms",
    "max_latency_ms"
]

summary = []

for profile in target_rates:

    group = [
        row for row in measurements
        if row["load_profile"] == profile
    ]

    if len(group) != 3:
        raise RuntimeError(
            f"{profile}: expected 3 runs"
        )

    result = {
        "load_profile": profile,
        "runs": len(group),
        "target_rate": target_rates[profile]
    }

    print(f"\n===== {profile} =====\n")

    for metric in metric_names:

        values = [row[metric] for row in group]

        mean = st.mean(values)
        std = st.stdev(values)

        result[f"{metric}_mean"] = round(mean, 3)
        result[f"{metric}_std"] = round(std, 3)

        print(
            f"{metric:24} "
            f"{mean:10.2f} +/- {std:.2f}"
        )

    negative = sum(
        row["negative_latencies"] for row in group
    )

    result["negative_latencies"] = negative

    print(f"Negative latencies: {negative}")

    summary.append(result)


def save_csv(filename, rows):

    with (RESULTS / filename).open(
        "x", encoding="utf-8", newline=""
    ) as f:

        writer = csv.DictWriter(
            f,
            fieldnames=list(rows[0].keys())
        )

        writer.writeheader()
        writer.writerows(rows)


save_csv("run_metrics.csv", measurements)
save_csv("performance_summary.csv", summary)

print("\nExperiment statistics saved.")
