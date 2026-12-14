
import sqlite3
import json
from pathlib import Path
from collections import Counter

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "experiment_01"

DB = RESULTS / "aggregates.sqlite3"

runs = json.loads(
    (RESULTS / "selected_runs.json").read_text(
        encoding="utf-8"
    )
)

# Исключаем технические идентификаторы
EXCLUDED_COLUMNS = {
    "id",
    "group_id",
    "run_id",
    "load_profile"
}


def get_signature(conn, run_id):

    events = conn.execute("""
        SELECT event_id
        FROM event_metrics
        WHERE run_id = ?
    """, (run_id,)).fetchall()

    aggregates = conn.execute("""
        SELECT *
        FROM aggregate_totals
        WHERE run_id = ?
    """, (run_id,)).fetchall()

    if len(events) != 1000:
        raise RuntimeError(
            f"{run_id}: unexpected event count"
        )

    if not aggregates:
        raise RuntimeError(
            f"{run_id}: aggregates not found"
        )

    event_signature = Counter(
        row["event_id"] for row in events
    )

    aggregate_signature = Counter(
        tuple(
            (key, row[key])
            for key in row.keys()
            if key not in EXCLUDED_COLUMNS
        )
        for row in aggregates
    )

    return event_signature, aggregate_signature


with sqlite3.connect(
    f"file:{DB}?mode=ro", uri=True
) as conn:

    conn.row_factory = sqlite3.Row

    reference = next(
        run for run in runs
        if run["load_profile"] == "LOW"
    )

    reference_id = reference["run_id"]

    reference_events, reference_aggregates = (
        get_signature(conn, reference_id)
    )

    results = []

    print("\n===== CONSISTENCY CHECK =====\n")

    for run in runs:

        run_id = run["run_id"]

        events, aggregates = get_signature(
            conn, run_id
        )

        events_match = events == reference_events
        aggregates_match = (
            aggregates == reference_aggregates
        )

        passed = events_match and aggregates_match

        results.append({
            "run_id": run_id,
            "load_profile": run["load_profile"],
            "events_match": events_match,
            "aggregates_match": aggregates_match,
            "passed": passed
        })

        status = "PASS" if passed else "FAIL"

        print(
            f'{run["load_profile"]:8} | '
            f'Events: {str(events_match):5} | '
            f'Aggregates: {str(aggregates_match):5} | '
            f'{status}'
        )

passed_count = sum(
    result["passed"] for result in results
)

print("\n=============================")
print(f"Passed: {passed_count}/{len(results)}")

with (RESULTS / "consistency_check.json").open(
    "x", encoding="utf-8"
) as f:
    json.dump({
        "reference_run_id": reference_id,
        "passed": passed_count,
        "total": len(results),
        "results": results
    }, f, indent=2)

if passed_count == len(results):
    print("ALL CONSISTENCY CHECKS PASSED")
else:
    raise RuntimeError("Consistency check failed")
