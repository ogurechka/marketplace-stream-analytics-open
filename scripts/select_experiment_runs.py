
import sqlite3
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "experiment_01"
DB = RESULTS / "aggregates.sqlite3"

with sqlite3.connect(
    f"file:{DB}?mode=ro", uri=True
) as conn:

    conn.row_factory = sqlite3.Row

    runs = [
        dict(row)
        for row in conn.execute("""
            SELECT
                run_id,
                load_profile,
                COUNT(*) AS event_count,
                MIN(processed_at_ms) AS first_processed
            FROM event_metrics
            GROUP BY run_id, load_profile
            ORDER BY first_processed
        """)
    ]

selected = []

for profile in ("LOW", "MEDIUM", "HIGH"):

    complete = [
        run for run in runs
        if run["load_profile"] == profile
        and run["event_count"] == 1000
    ]

    expected = 5 if profile == "LOW" else 3

    if len(complete) != expected:
        raise RuntimeError(
            f"{profile}: expected {expected} complete runs, "
            f"found {len(complete)}. "
            "Manual selection required."
        )

    if profile == "LOW":
        complete = complete[2:]

    selected.extend(complete)

selected_ids = {run["run_id"] for run in selected}

print("\n===== EXPERIMENT RUNS =====\n")

for run in runs:
    status = (
        "SELECTED"
        if run["run_id"] in selected_ids
        else "EXCLUDED"
    )

    print(
        f'{run["load_profile"]:8} | '
        f'{run["event_count"]:5} | '
        f'{status:8} | '
        f'{run["run_id"]}'
    )

with (RESULTS / "selected_runs.json").open(
    "x", encoding="utf-8"
) as f:
    json.dump(selected, f, indent=2)

print(f"\nSelected runs: {len(selected)}")
print("Selection saved successfully.")
